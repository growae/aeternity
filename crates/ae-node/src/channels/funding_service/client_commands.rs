use super::*;
use crate::channels::{
    update_service::{Command as ClientCommand, CommandError as ClientError, Kind, Reply},
    update_session,
};
use ae_channels::client::early;
impl Driver {
    pub(super) async fn incoming_message(
        &mut self,
        exchange: &Exchange,
        frame: &Received,
    ) -> Result<(), Error> {
        let codec::Message::Inband {
            channel_id,
            from,
            to,
            info,
        } = frame.message().map_err(Error::Codec)?
        else {
            return Err(Error::Configuration);
        };
        let p = exchange.opening().negotiation().parameters();
        let (me, other) = if self.role == Role::Initiator {
            (p.initiator, p.responder)
        } else {
            (p.responder, p.initiator)
        };
        let channel = exchange.channel().ok_or(Error::Configuration)?;
        if let Ok(notice) = ae_channels::inband::incoming(
            self.reports.connected(),
            &channel,
            channel_id,
            &me,
            &other,
            from,
            to,
            self.config.message_forwarding,
        ) {
            let logged = self
                .reports
                .prepare_peer(
                    client::Direction::Received,
                    &frame.message().map_err(Error::Codec)?,
                )
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.reports.commit_history(logged);
            // The peer frame has already been consumed and logged. A slow
            // client must only delay its notice, never replay the receive.
            FundingReport::Inband {
                message: client::Payload::Message {
                    from: Arc::from(from),
                    to: Arc::from(to),
                    info: Arc::from(info),
                },
                notice,
            }
            .deliver(&mut self.reports, self.config.operation_timeout)
            .await?;
        }
        Ok(())
    }
    pub(super) async fn client_command(
        &mut self,
        name: &'static str,
        exchange: Option<&mut Exchange>,
        command: ClientCommand,
    ) -> Result<(), Error> {
        let deadline = command.limit.deadline();
        if deadline <= Instant::now() {
            command.answer(Err(ClientError::Timeout));
            return Ok(());
        }
        let state = early::State::from_name(name).ok_or(Error::Configuration)?;
        if let Kind::Unilateral { kind, .. } = &command.kind {
            // The funding owner has not committed a stable signed state yet.
            // In particular, do not postpone solo calls behind create signing.
            let error = if state == early::State::AwaitingOpen {
                ClientError::NotReady
            } else {
                let error = ae_channels::unilateral::flow::command(*kind, false)
                    .err()
                    .map(update_session::Error::UnilateralState)
                    .unwrap_or(update_session::Error::Phase);
                ClientError::Round(Box::new(error))
            };
            command.answer(Err(error));
            return Ok(());
        }
        if let Kind::Message { from, to, info } = &command.kind {
            if state == early::State::AwaitingOpen {
                command.answer(Err(ClientError::NotReady));
                return Ok(());
            }
            let (participants, channel, sender) = if let Some(exchange) = exchange.as_ref() {
                let p = exchange.opening().negotiation().parameters();
                let channel = exchange
                    .channel()
                    .or_else(|| exchange.opening().negotiation().temporary_id());
                (
                    (p.initiator, p.responder),
                    channel,
                    Some(exchange.opening().sender()),
                )
            } else {
                (
                    self.participants.ok_or(Error::Configuration)?,
                    self.opening_channel,
                    self.opening_sender.clone(),
                )
            };
            let (me, other) = if self.role == Role::Initiator {
                participants
            } else {
                (participants.1, participants.0)
            };
            let result = super::super::message::Outgoing::new(
                &me,
                &other,
                from.as_ref(),
                to,
                info,
                self.config.message_forwarding,
            )
            .and_then(|message| {
                message.send(
                    &mut self.reports,
                    channel.as_ref(),
                    sender.as_ref(),
                    deadline,
                )
            })
            .map(|()| Reply::Done)
            .map_err(|e| ClientError::Round(Box::new(e)));
            if result.is_ok() && channel.is_none() {
                self.unbound_message = true;
            }
            command.answer(result);
            return Ok(());
        }
        if let Kind::Reattach { attachment, token } = &command.kind {
            let result = self
                .reports
                .reattach(
                    name,
                    None,
                    attachment.clone(),
                    token.clone(),
                    deadline.min(self.deadline()),
                )
                .await
                .map(|()| Reply::Done)
                .map_err(|e| {
                    if matches!(e, client::Error::NotReady) {
                        ClientError::NotReady
                    } else {
                        ClientError::Client(Box::new(e))
                    }
                });
            if result.is_ok() {
                self.inbox
                    .control
                    .as_mut()
                    .expect("command owner")
                    .monitor(&self.reports);
            }
            command.answer(result);
            return Ok(());
        }
        if let Kind::Signature { tag, .. } | Kind::Rejection { tag, .. } = &command.kind {
            if state == early::State::Closed {
                match &command.kind {
                    Kind::Signature { tag, signed } => {
                        self.reports.log_dropped_signature("unknown", *tag, signed)
                    }
                    Kind::Rejection { tag, code } => self
                        .reports
                        .log_dropped_signature_error("unknown", *tag, *code),
                    _ => unreachable!(),
                }
                .map_err(|e| Error::Client(Box::new(e)))?;
                command.answer(Ok(Reply::Done));
                return Ok(());
            }
            let expected = exchange
                .as_ref()
                .and_then(|e| e.sign_request().map(|(tag, _)| signatures::tag(tag)));
            match early::signature(state, expected, *tag) {
                early::Signature::Postpone => {
                    return self
                        .inbox
                        .events
                        .postpone(name, Input::Command(command))
                        .map_err(|_| Error::Capacity);
                }
                early::Signature::Protocol => {
                    command.answer(Ok(Reply::Done));
                    self.reports
                        .log_close_atom("protocol_error")
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    return Err(Error::Opening(ae_channels::opening::Error::Protocol));
                }
                early::Signature::Accept => (),
            }
            if matches!(command.kind, Kind::Rejection { .. }) {
                command.answer(Ok(Reply::Done));
                // Initial funding has no stable signed state to recover.
                // The callback raises before it can return its tentative
                // receive row, so terminate/3 sees the prior history.
                return Err(Error::NativeException("function_clause"));
            }
            let Kind::Signature { tag, signed } = &command.kind else {
                unreachable!()
            };
            let tag = match tag {
                signing::Tag::Create => SignTag::Create,
                signing::Tag::FundingCreated => SignTag::FundingCreated,
                _ => unreachable!("funding signing operation"),
            };
            let result = self
                .accept_signature(
                    exchange.expect("funding signing operation"),
                    tag,
                    signed.as_ref().clone(),
                    deadline,
                )
                .await?;
            let result = result.map(|()| Reply::Done).map_err(|error| match error {
                CommandError::Signature(error) => {
                    ClientError::Round(Box::new(update_session::Error::Client(error)))
                }
                _ => unreachable!("signature callback result"),
            });
            command.answer(result);
            return Ok(());
        }
        if matches!(
            command.kind,
            Kind::Query { .. } | Kind::PruneCalls | Kind::LogKeep(_)
        ) {
            if state == early::State::AwaitingOpen {
                command.answer(Err(ClientError::NotReady));
                return Ok(());
            }
            let result = match &command.kind {
                Kind::Query { request, maximum } => {
                    use ae_channels::query::{self, Admission};
                    match query::admission(name, request) {
                        Admission::Postpone => {
                            return self
                                .inbox
                                .events
                                .postpone(name, Input::Command(command))
                                .map_err(|_| Error::Capacity);
                        }
                        Admission::UnknownRequest => Err(ClientError::UnknownRequest),
                        Admission::NotReady => Err(ClientError::NotReady),
                        Admission::Ready => {
                            let ledger = exchange
                                .as_ref()
                                .map(|e| e.opening().negotiation().ledger())
                                .or(self.opening_ledger.as_deref())
                                .ok_or(Error::Configuration)?;
                            query::read(ledger, request, *maximum)
                                .map(Reply::Query)
                                .map_err(ClientError::Query)
                        }
                    }
                }
                Kind::PruneCalls => {
                    if let Some(exchange) = exchange {
                        exchange.prune_local_calls();
                    }
                    // Before the exchange exists the brand-new ledger's call cache is empty.
                    Ok(Reply::Done)
                }
                Kind::LogKeep(keep) => self
                    .reports
                    .change_log_keep(*keep)
                    .map(|()| Reply::Done)
                    .map_err(|e| {
                        ClientError::Round(Box::new(update_session::Error::Client(Box::new(e))))
                    }),
                _ => unreachable!(),
            };
            command.answer(result);
            return Ok(());
        }
        let request = match &command.kind {
            #[cfg(test)]
            Kind::Inspection(_) => {
                // The observation requires an established update owner.
                command.answer(Err(ClientError::NotReady));
                return Ok(());
            }
            Kind::History(_) => early::Call::History,
            // Abort is a call. The awaiting_open gate precedes the
            // funding-specific refusal, unlike a signed error cast.
            Kind::Abort { .. } => early::Call::Abort,
            Kind::Contract { .. }
            | Kind::AssumeDepth(_)
            | Kind::Update { .. }
            | Kind::Adjustment(_)
            | Kind::Mutual { .. }
            | Kind::ForceProgress { .. }
            | Kind::Leave => early::Call::Transition,
            // These constructors are only on an established Handle.
            Kind::Attach(_) | Kind::Handoff => {
                unreachable!("established client method")
            }
            Kind::Reattach { .. }
            | Kind::Unilateral { .. }
            | Kind::Message { .. }
            | Kind::Query { .. }
            | Kind::PruneCalls
            | Kind::LogKeep(_)
            | Kind::Signature { .. }
            | Kind::Rejection { .. } => unreachable!(),
        };
        match early::call(state, request) {
            early::Action::Postpone => self
                .inbox
                .events
                .postpone(name, Input::Command(command))
                .map_err(|_| Error::Capacity)?,
            early::Action::Error(reason) => command.answer(Err(match reason {
                "not_ready" => ClientError::NotReady,
                "not_allowed_now" => ClientError::NotAllowedNow,
                "unknown_request" => ClientError::UnknownRequest,
                _ => unreachable!(),
            })),
            early::Action::History => {
                let Kind::History(query) = &command.kind else {
                    unreachable!()
                };
                let result = self
                    .reports
                    .history_snapshot(query)
                    .map(Reply::History)
                    .map_err(|e| {
                        ClientError::Round(Box::new(update_session::Error::Client(Box::new(e))))
                    });
                command.answer(result);
            }
        }
        Ok(())
    }
}
