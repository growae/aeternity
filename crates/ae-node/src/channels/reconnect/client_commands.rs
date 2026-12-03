use super::*;
use crate::channels::update_service::{CommandError, Kind, Reply};
use ae_channels::{client::early, query};
impl Session {
    pub(super) fn waiting_state(&self) -> &'static str {
        match (self.stage, self.role) {
            (Stage::Connect, Role::Initiator) => "awaiting_connect",
            (_, Role::Initiator) => "reestablish_init",
            (_, Role::Responder) => "awaiting_reestablish",
        }
    }
    pub(super) async fn client_input(
        &mut self,
        name: &'static str,
        input: Input,
        deadline: Instant,
    ) -> Result<(), Error> {
        match input {
            Input::Command(command) => self.command = Some(command),
            Input::Peer(frame) if self.stage == Stage::Receive => {
                self.frame = Some(frame);
                return Ok(());
            }
            input => {
                self.recovered
                    .as_mut()
                    .unwrap()
                    .restored
                    .inbox
                    .events
                    .postpone(name, input)
                    .map_err(|_| Error::Capacity)?;
                return Err(Error::Binding);
            }
        }
        self.finish_client_command(deadline).await
    }
    pub(super) async fn finish_client_command(&mut self, deadline: Instant) -> Result<(), Error> {
        let name = self.waiting_state();
        let command = self.command.as_ref().expect("owned client callback");
        if command.deadline <= Instant::now() {
            self.command
                .take()
                .unwrap()
                .answer(Err(CommandError::Timeout));
            return Ok(());
        }
        let deadline = command.deadline.min(deadline);
        if let Kind::Message { from, to, info } = &command.kind {
            let recovered = self.recovered.as_mut().unwrap();
            let (me, other) = if self.role == Role::Initiator {
                (recovered.channel.initiator.0, recovered.channel.responder.0)
            } else {
                (recovered.channel.responder.0, recovered.channel.initiator.0)
            };
            let sender = self.transport.as_ref().map(|t| t.sender());
            let queue = sender.is_none() && self.role == Role::Initiator;
            let result = if queue && self.pending_messages.len() >= super::super::inbox::MAILBOX {
                Err(CommandError::Capacity)
            } else {
                super::super::message::Outgoing::new(
                    &me,
                    &other,
                    from.as_ref(),
                    to,
                    info,
                    self.config.forwarding,
                )
                .and_then(|message| {
                    message.send(
                        &mut recovered.restored.reports,
                        Some(&self.binding.channel),
                        sender.as_ref(),
                        deadline,
                    )?;
                    if queue {
                        self.pending_messages.push_back(message);
                    }
                    Ok(Reply::Done)
                })
                .map_err(|e| CommandError::Round(Box::new(e)))
            };
            // A responder without an attached Noise session sends a cast to
            // undefined in the reference: it logs and acknowledges, but does
            // not retain that message for a future peer.
            self.command.take().unwrap().answer(result);
            return Ok(());
        }
        let restored = &mut self.recovered.as_mut().unwrap().restored;
        let result = match &command.kind {
            Kind::Signature { .. } | Kind::Rejection { .. } => {
                restored
                    .inbox
                    .events
                    .postpone(name, Input::Command(self.command.take().unwrap()))
                    .map_err(|_| Error::Capacity)?;
                return Ok(());
            }
            Kind::Reattach { attachment, token } => restored
                .reports
                .reattach(
                    name,
                    Some(&restored.owner),
                    attachment.clone(),
                    token.clone(),
                    deadline,
                )
                .await
                .map(|()| Reply::Done)
                .map_err(|e| CommandError::Client(Box::new(e))),
            Kind::Query { request, maximum } => match query::admission(name, request) {
                query::Admission::Ready => query::read(&restored.state, request, *maximum)
                    .map(Reply::Query)
                    .map_err(CommandError::Query),
                query::Admission::UnknownRequest => Err(CommandError::UnknownRequest),
                query::Admission::NotReady => Err(CommandError::NotReady),
                query::Admission::Postpone => {
                    restored
                        .inbox
                        .events
                        .postpone(name, Input::Command(self.command.take().unwrap()))
                        .map_err(|_| Error::Capacity)?;
                    return Ok(());
                }
            },
            Kind::PruneCalls => {
                Arc::make_mut(&mut restored.state).prune_calls();
                Ok(Reply::Done)
            }
            Kind::LogKeep(keep) => restored
                .reports
                .change_log_keep(*keep)
                .map(|()| Reply::Done)
                .map_err(|e| CommandError::Client(Box::new(e))),
            Kind::History(query) => restored
                .reports
                .history_snapshot(query)
                .map(Reply::History)
                .map_err(|e| CommandError::Client(Box::new(e))),
            Kind::Contract { .. }
            | Kind::Update { .. }
            | Kind::Adjustment(_)
            | Kind::Mutual { .. }
            | Kind::ForceProgress { .. }
            | Kind::Leave => {
                let state = early::State::from_name(name).ok_or(Error::Configuration)?;
                match early::call(state, early::Call::Transition) {
                    early::Action::Error("unknown_request") => Err(CommandError::UnknownRequest),
                    _ => return Err(Error::Configuration),
                }
            }
            Kind::Unilateral { kind, .. } => {
                // A restored owner cannot transfer into the live solo driver
                // before its transport and watcher have been established.
                let error = ae_channels::unilateral::flow::command(*kind, false)
                    .err()
                    .map(update_session::Error::UnilateralState)
                    .unwrap_or(update_session::Error::Phase);
                Err(CommandError::Round(Box::new(error)))
            }
            // These constructors require an established update Handle.
            Kind::Attach(_) | Kind::Handoff => {
                return Err(Error::Binding);
            }
            Kind::Message { .. } => unreachable!(),
        };
        self.command.take().unwrap().answer(result);
        Ok(())
    }
}
