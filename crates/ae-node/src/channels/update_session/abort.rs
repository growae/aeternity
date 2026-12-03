use super::*;
use signing::abort::{Action, Code};

pub(super) struct Pending {
    action: Action,
    code: Code,
    original_history: Option<client::Prepared>,
    reported: bool,
    closing: Option<bool>,
    sent: bool,
}
impl Session {
    // This synchronous client call differs from the signed-error cast: reject
    // wrong tags/phases immediately, and never emit a conflict report.
    pub async fn abort_signature(
        &mut self,
        requested: Option<signing::Tag>,
        code: Code,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check(deadline)?;
        let signing = (self.phase() == Phase::AwaitingSignature)
            .then(|| self.request().map(|r| r.tag))
            .flatten();
        let action = signing::abort::action(signing, requested).ok_or(Error::AbortNotAllowed)?;
        if code.bytes() > signing::MAX_BYTES - 512 {
            return Err(Error::Capacity);
        }
        self.abort = Some(Pending {
            action,
            code,
            original_history: Some(self.established.reports.history_checkpoint()),
            reported: false,
            closing: None,
            sent: false,
        });
        self.resume_abort(deadline).await
    }
    pub async fn resume_abort(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        if !self.abort.as_ref().ok_or(Error::Phase)?.reported {
            self.established
                .reports
                .report(
                    "info",
                    client::Payload::Info("aborted_update".into()),
                    None,
                    deadline,
                )
                .await
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.abort.as_mut().unwrap().reported = true;
        }
        if self.abort.as_ref().unwrap().closing.is_none() {
            // Read the current canonical channel after sending aborted_update.
            // A failed native call restores the original data/history even
            // though its report has already reached the client mailbox.
            let result = self
                .parent
                .channel_closing_observation(self.channel, Default::default(), deadline)
                .await;
            let closing = match result {
                Ok(observation) => match observation.channel {
                    Some(channel) => !channel.is_active(),
                    None => {
                        self.rollback_abort();
                        return Err(Error::AbortChannelMissing);
                    }
                },
                Err(error) => {
                    if !matches!(
                        &error,
                        super::super::closing::Error::Runtime(watch::Error::Timeout)
                    ) {
                        self.rollback_abort();
                    }
                    return Err(Error::Observation(Box::new(error)));
                }
            };
            self.abort.as_mut().unwrap().closing = Some(closing);
        }
        let pending = self.abort.as_ref().unwrap();
        if !pending.sent {
            if let Action::Recover(kind) = pending.action {
                let mut fallback = self.state();
                let round = fallback.latest_signed().map_err(|_| Error::Phase)?.0;
                if fallback.latest_half_signed().is_ok() {
                    Arc::make_mut(&mut fallback)
                        .fallback_to_stable()
                        .map_err(|_| Error::Phase)?;
                }
                let round =
                    num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, round.as_bytes());
                let logged = self
                    .established
                    .reports
                    .prepare_abort_error(
                        history::error_tag(kind),
                        self.channel,
                        round.clone(),
                        pending.code.clone(),
                    )
                    .map_err(|e| Error::Client(Box::new(e)))?;
                match &pending.code {
                    Code::Integer(code) => {
                        let message = codec::Rejected {
                            channel_id: &self.channel,
                            round,
                            error_code: (*code).into(),
                        };
                        let message = match kind {
                            checks::flow::PeerKind::Update => codec::Message::UpdateError(message),
                            checks::flow::PeerKind::Deposit => {
                                codec::Message::DepositError(message)
                            }
                            checks::flow::PeerKind::Withdraw => {
                                codec::Message::WithdrawError(message)
                            }
                            checks::flow::PeerKind::Shutdown => {
                                codec::Message::ShutdownError(message)
                            }
                        };
                        self.established.channel.post(&message, deadline)?;
                    }
                    Code::Binary(_) => {
                        self.established
                            .channel
                            .post_encoding_failure(codec::Error::Malformed, deadline)?;
                    }
                }
                self.established.reports.commit_history(logged);
                self.established.channel.replace_ledger(fallback);
            }
            self.abort.as_mut().unwrap().sent = true;
        }
        let closing = self.abort.as_ref().unwrap().closing.unwrap();
        self.enter_lifecycle(closing, deadline).await?;
        self.pending = None;
        self.solo = None;
        self.mutual = None;
        self.adjustment = None;
        self.leave = None;
        self.established.reports.abort_signing();
        self.abort = None;
        Ok(())
    }
    fn rollback_abort(&mut self) {
        if let Some(mut pending) = self.abort.take()
            && let Some(original) = pending.original_history.take()
        {
            self.established.reports.commit_history(original);
        }
    }
}
