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
pub(super) struct Pending {
    stage: Stage,
    keep_open: bool,
    notice: bool,
}
impl Pending {
    fn new(stage: Stage, keep_open: bool, notice: bool) -> Self {
        Self {
            stage,
            keep_open,
            notice,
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
                    // Logging a valid leave must not strand the accepted
                    // transition, including a responder that stays open.
                    let reports = &mut self.established.reports;
                    let received = reports
                        .prepare_leave_peer(client::Direction::Received, &message)
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    reports.commit_history(received);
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
                    // A terminating owner can use the reserved leave, died and
                    // debug slots. A continuing responder keeps its normal limit.
                    if self.driver_active && !p.keep_open {
                        self.established.reports.release_exit_slots();
                    }
                    // The report stages its own eviction until delivery.
                    // Only a successful cache commit can add the close row.
                    self.established
                        .reports
                        .report_transition_with_notice("leave", payload, notice, deadline)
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
                    self.begin_terminal_error("channel_id_mismatch")?;
                    self.leave.as_mut().unwrap().stage = Stage::Fail;
                }
                Stage::Fail => {
                    self.publish_terminal_error(deadline).await?;
                    return Err(Error::LeaveChannel);
                }
            }
        }
    }
}
