use super::*;
use ae_channels::leave::{self as policy, Peer};
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    AwaitAck,
    Receive { acknowledge: bool, awaiting: bool },
    Ack { retain: bool },
    Report,
    Cache,
    Complete,
    Reject,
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
fn post_leave(
    established: &mut Established,
    message: &codec::Message<'_>,
    deadline: Instant,
) -> Result<(), Error> {
    let logged = established
        .reports
        .prepare_leave_peer(client::Direction::Sent, message)
        .map_err(|e| Error::Client(Box::new(e)))?;
    established.channel.post(message, deadline)?;
    established.reports.commit_history(logged);
    Ok(())
}
impl Session {
    pub(in crate::channels) fn failed_leave_reason(&self) -> Option<&'static str> {
        let p = self.leave.as_ref()?;
        (p.stage == Stage::Fail && p.error_sent).then_some("channel_id_mismatch")
    }
    pub(in crate::channels) fn begin_leave(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        if self.phase() != Phase::Open {
            return Err(Error::Phase);
        }
        // Native sends before replying to the local leave call.
        post_leave(
            &mut self.established,
            &codec::Message::Leave {
                channel_id: &self.channel,
            },
            deadline,
        )?;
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
        let awaiting = self.phase() == Phase::AwaitingLeaveAck;
        match policy::incoming(
            awaiting,
            acknowledgement,
            channel == self.channel,
            self.role(),
            keep_running,
        ) {
            Peer::Ignore => (),
            Peer::WrongChannel => self.leave = Some(Pending::new(Stage::Reject, false, false)),
            Peer::Finish {
                acknowledge,
                keep_open,
                notice,
            } => {
                self.leave = Some(Pending::new(
                    Stage::Receive {
                        acknowledge,
                        awaiting,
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
                Stage::Receive {
                    acknowledge,
                    awaiting,
                } => {
                    // Only accepted frames reach this stage. The matching channel
                    // ID is sufficient to resume after history backpressure.
                    let channel = self.channel;
                    let message = if acknowledge {
                        codec::Message::Leave {
                            channel_id: &channel,
                        }
                    } else {
                        codec::Message::LeaveAck {
                            channel_id: &channel,
                        }
                    };
                    if p.keep_open {
                        // A continuing responder can hand off and retry the frame.
                        self.log_peer(client::Direction::Received, &message)?;
                    } else {
                        let reports = &mut self.established.reports;
                        let received = reports
                            .prepare_leave_peer(client::Direction::Received, &message)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        reports.commit_history(received);
                    }
                    self.leave.as_mut().unwrap().stage = if acknowledge {
                        Stage::Ack { retain: awaiting }
                    } else {
                        Stage::Report
                    };
                }
                Stage::Ack { retain } => {
                    let message = codec::Message::LeaveAck {
                        channel_id: &self.channel,
                    };
                    // aesc_fsm:open sends the ack but continues with D1. Only
                    // awaiting_leave_ack retains the returned send history.
                    if retain {
                        post_leave(&mut self.established, &message, deadline)?;
                    } else {
                        self.established.channel.post(&message, deadline)?;
                    }
                    self.leave.as_mut().unwrap().stage = Stage::Report;
                }
                Stage::Report => {
                    let state = self.state();
                    let (_, signed) = state.latest_signed().map_err(|_| Error::Phase)?;
                    let payload =
                        client::signed_payload(signed).map_err(|e| Error::Client(Box::new(e)))?;
                    let notice = p.notice.then(|| "keep_running".into());
                    if !p.keep_open {
                        self.established
                            .reports
                            .reserve_leave_close(&payload, notice.as_deref())
                            .map_err(|e| Error::Client(Box::new(e)))?;
                    }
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
                                .channel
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
                    self.established.channel.cached_base = Some(next);
                    self.leave.as_mut().unwrap().stage = Stage::Complete;
                }
                Stage::Complete => {
                    if !p.keep_open {
                        self.established
                            .reports
                            .log_close_atom("leave")
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.lifecycle = chain::Lifecycle::Stopped(Stop::Leave);
                    }
                    self.leave = None;
                    return Ok(());
                }
                Stage::Reject => {
                    self.established
                        .reports
                        .begin_close_error("channel_id_mismatch")
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.leave.as_mut().unwrap().stage = Stage::Fail;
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
                            match self.established.channel.try_send(
                                &codec::Message::Error(codec::Data {
                                    channel_id: &self.channel,
                                    data: b"channel_id_mismatch",
                                }),
                                deadline,
                            ) {
                                Ok(Some(ticket)) => {
                                    self.leave.as_mut().unwrap().error_send =
                                        Some(Box::pin(ticket.wait()))
                                }
                                Ok(None) | Err(_) => {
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
