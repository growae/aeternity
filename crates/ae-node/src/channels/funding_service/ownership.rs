use super::*;
use ae_channels::{funding::exchange::Failure, noise::session::Sender, opening as core};
use std::{future::Future, pin::Pin};

type Operation<T> = Pin<Box<dyn Future<Output = Result<T, core::Error>> + Send>>;

// The run loop borrows these resources. In-progress transport operations are
// owned futures too: cancelling the run loop must not drop a handshake or an
// attachment callback before terminal reports. At most one phase is occupied.
#[derive(Default)]
pub(super) struct Owned {
    pub start: Option<opening::Start>,
    pub opening_history: Option<client::Prepared>,
    pub update_exit: Option<client::ExitReason>,
    pub peer_close: Option<(client::PeerClose, [u8; 32], Sender)>,
    pub connecting: Option<Operation<core::Pending>>,
    pub responder: Option<Box<core::Responder>>,
    pub attaching: Option<Operation<core::AttachmentOutcome>>,
    pub receiving: Option<Operation<core::Pending>>,
    pub pending: Option<core::Pending>,
    pub accepted: Option<Accepted>,
    pub exchange: Option<Exchange>,
    pub funding: Option<funding::Funding>,
}
impl Owned {
    // Only signed/3 closes with an error tuple for a rejected funding lock.
    // A failed exchange setup has no peer lock or final channel to report.
    fn rejected_lock(&self, error: &Failure) -> Option<(&'static str, [u8; 32], Sender)> {
        let exchange = self.funding.as_ref()?.exchange();
        if exchange.phase() != Phase::Signed {
            return None;
        }
        let reason = match error {
            Failure::TemporaryId => "temporary_channel_id_mismatch",
            Failure::ChannelId => "channel_id_mismatch",
            _ => return None,
        };
        Some((reason, exchange.channel()?, exchange.opening().sender()))
    }

    async fn shutdown(mut self, parent: &runtime::Handle) {
        drop(self.connecting.take());
        drop(self.attaching.take());
        drop(self.receiving.take());
        drop(self.responder.take());
        if let Some(opening::Start::Accepted(opening)) = self.start.take() {
            parent
                .retire_channel_transport(opening.begin_shutdown())
                .await;
        }
        if let Some(pending) = self.pending.take() {
            parent
                .retire_channel_transport(pending.begin_shutdown())
                .await;
        }
        if let Some(accepted) = self.accepted.take() {
            parent
                .retire_channel_transport(accepted.begin_shutdown())
                .await;
        }
        if let Some(exchange) = self.exchange.take() {
            parent
                .retire_channel_transport(exchange.begin_shutdown())
                .await;
        }
        if let Some(funding) = self.funding.take() {
            funding.shutdown().await;
        }
    }
}
impl Driver {
    fn peer_funding_reason(
        role: Role,
        error: &AsyncError<authentication::Error>,
    ) -> client::ExitReason {
        use ae_chain::channel::{authentication::Error as Check, pin::Error as Pin};
        use ae_execution::channels::state::Error as State;
        use authentication::Error::Verification;
        // accepted/3 and half_signed/3 unwrap {error, Reason} before close/2.
        // These atoms never send the generic peer error used by signed/3.
        let reason = match error {
            AsyncError::Protocol(Failure::TemporaryId) => {
                // The temporary ID is matched in the callback head, before logging.
                return client::ExitReason::Exception("function_clause".into());
            }
            // In accepted/3 the update list is decoded outside the transaction
            // catch. Unrecognized update types and versions fail by clause.
            AsyncError::Protocol(Failure::UpdateFields(fields)) => {
                return client::ExitReason::IllegalTemplateOrValues(fields.clone());
            }
            AsyncError::Protocol(Failure::Update(ae_tx::Error::UnsupportedVersion)) => {
                return client::ExitReason::Exception("function_clause".into());
            }
            AsyncError::Protocol(Failure::Transaction(error)) if !error.is_operational() => {
                match role {
                    Role::Responder => "invalid_funding",
                    Role::Initiator => "invalid_funding_ack",
                }
            }
            // The funding callbacks catch raised errors inside the transaction
            // check, including a GA account missing at the current top.
            AsyncError::Validation(Verification(Check::NativeException)) => "invalid_funding",
            AsyncError::Authentication(Verification(Check::NativeException)) => {
                "invalid_funding_ack"
            }
            // verify_signatures_onchain_skip/2 maps a rejected create check
            // to bad_signature in both funding callbacks. Operational failures
            // still belong to the local service.
            AsyncError::Validation(Verification(Check::Rejected(_)))
            | AsyncError::Authentication(Verification(Check::Rejected(_))) => "bad_signature",
            AsyncError::Validation(Verification(Check::Pin(error))) => match error {
                Pin::UnknownHash => "unknown_block_hash",
                Pin::TooOld => "block_hash_too_old",
                Pin::TooNew => "block_hash_too_new",
                Pin::InFork => "block_hash_in_fork",
                Pin::MalformedHash | Pin::Repository(_) => {
                    return client::ExitReason::Local("service_failure".into());
                }
            },
            AsyncError::Protocol(Failure::State(State::Rejected("bad_state_hash"))) => {
                "bad_state_hash"
            }
            AsyncError::Validation(Verification(Check::NotCreateTransaction))
            | AsyncError::Authentication(Verification(Check::NotCreateTransaction)) => {
                "not_create_tx"
            }
            _ => return client::ExitReason::Local("service_failure".into()),
        };
        client::ExitReason::Atom(reason.into())
    }
    async fn peer_funding_exit(
        &mut self,
        error: &AsyncError<authentication::Error>,
    ) -> client::ExitReason {
        let exit = Self::peer_funding_reason(self.role, error);
        if let client::ExitReason::Atom(reason) = &exit {
            let _ = self.reports.log_close_atom(reason);
            if matches!(
                reason.as_str(),
                "bad_signature" | "bad_state_hash" | "not_create_tx"
            ) {
                self.reports.release_exit_slots();
                let _ = self.info(reason).await;
                return client::ExitReason::Atom("normal".into());
            }
        }
        exit
    }

    pub(super) async fn finish(
        mut self,
        mut owned: Owned,
        result: Result<(), Error>,
    ) -> Result<Established, Error> {
        match result {
            Ok(()) => Ok(Established {
                channel: owned.funding.take().expect("completed funding").into_live(),
                reports: self.reports,
                inbox: self.inbox,
                continuation: None,
                client_may_disconnect: self.may_disconnect,
            }),
            Err(error) => {
                let reason = match &error {
                    Error::Authentication(error) => match owned.update_exit.take() {
                        Some(reason) => reason,
                        None => self.peer_funding_exit(error).await,
                    },
                    Error::Exchange(failure) => {
                        if let Some((reason, channel, sender)) = owned.rejected_lock(failure) {
                            self.reports.release_exit_slots();
                            let deadline = self.deadline();
                            let mut close = client::PeerClose::new(reason);
                            let _ = close.publish(&mut self.reports, deadline).await;
                            owned.peer_close = Some((close, channel, sender));
                            client::ExitReason::Error(reason.into())
                        } else {
                            client::ExitReason::Local("service_failure".into())
                        }
                    }
                    Error::Registry(super::super::registry::Error::Duplicate) => {
                        client::ExitReason::Exception("badarg".into())
                    }
                    Error::NativeException(reason) => {
                        client::ExitReason::Exception((*reason).into())
                    }
                    Error::Timer(timers::Error::Negative) => {
                        client::ExitReason::Exception("bad_action_from_state_function".into())
                    }
                    Error::Input(inputs::Error::Create(
                        ae_channels::funding::Error::IllegalInteger { field, value },
                    )) => client::ExitReason::IllegalField {
                        field,
                        value: value.clone(),
                    },
                    Error::Input(inputs::Error::Create(ae_channels::funding::Error::TooLowFee)) => {
                        client::ExitReason::Exception("too_low_fee".into())
                    }
                    Error::EventTimeout(_) => client::ExitReason::Atom("normal".into()),
                    Error::Funding(e)
                        if matches!(e.as_ref(), funding::Error::EventTimeout { .. }) =>
                    {
                        client::ExitReason::Atom("normal".into())
                    }
                    // A rejected create enters fallback_to_stable_state/1 before
                    // there is a signed state. A failed worker or a later watch
                    // lookup is not a rejection of this broadcast.
                    Error::Funding(e)
                        if matches!(e.as_ref(), funding::Error::Pool(error) if !error.is_operational())
                            && owned.funding.as_ref().is_some_and(|funding| {
                                funding.exchange().phase() == Phase::AwaitingBroadcast
                            }) =>
                    {
                        client::ExitReason::Exception("function_clause".into())
                    }
                    Error::PeerClosed => client::ExitReason::Atom("disconnect".into()),
                    Error::Funding(error) if matches!(error.as_ref(), funding::Error::Closed) => {
                        client::ExitReason::Atom("disconnect".into())
                    }
                    Error::ClientDisconnected => {
                        client::ExitReason::Atom("client_disconnected".into())
                    }
                    Error::Opening(core::Error::Protocol) => {
                        client::ExitReason::Atom("protocol_error".into())
                    }
                    // check_accept_msg/2 matches the temporary ID in its head,
                    // before checking the chain hash or entering close/2.
                    Error::Opening(core::Error::WrongTemporaryId) => {
                        client::ExitReason::Exception("function_clause".into())
                    }
                    Error::Opening(core::Error::ChainHashMismatch) => {
                        client::ExitReason::Error("chain_hash_mismatch".into())
                    }
                    Error::ClosedConfirmed => client::ExitReason::Atom("normal".into()),
                    Error::ZombieChannel => client::ExitReason::Atom("zombie_channel".into()),
                    Error::UnexpectedChainChange => {
                        client::ExitReason::Error("unexpected_tx_on_chain".into())
                    }
                    Error::Stopped => client::ExitReason::Local("stopped".into()),
                    Error::Runtime(_) => client::ExitReason::Local("runtime_unavailable".into()),
                    _ => client::ExitReason::Local("service_failure".into()),
                };
                if reason.is_exception()
                    && let Some(history) = owned.opening_history.take()
                {
                    self.reports.commit_history(history);
                }
                let deadline = self.deadline();
                // OTP does not call terminate for a failed init callback.
                // Invalid initial timer terms fail before fsm_up/ack; negative
                // numeric timers fail when OTP installs the action after ack.
                // A valid action can still fail inside erlang:start_timer.
                // That exception bypasses terminate/3, including the final
                // died and debug reports. The transport still needs cleanup.
                let timer_failed = matches!(error, Error::Timer(timers::Error::ClockRange))
                    || matches!(&error, Error::Funding(e) if matches!(e.as_ref(), funding::Error::Timer(timers::Error::ClockRange)));
                if self.initialization.acknowledged() && !timer_failed {
                    // The native generic error is a cast. Only transport shutdown
                    // waits for the write, so client death and debug reports can
                    // proceed while peer credit is unavailable.
                    if let Some((close, channel, sender)) = owned.peer_close.take() {
                        close
                            .terminate(self.reports, &sender, &channel, deadline)
                            .await;
                    } else {
                        // Explicit stop and local service failures retain their
                        // original bounded attempt on the ordinary queue.
                        if !matches!(reason, client::ExitReason::Local(_)) {
                            self.reports.release_exit_slots();
                        }
                        let _ = self.reports.terminate(reason, deadline).await;
                    }
                }
                owned.shutdown(&self.parent).await;
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn funding_decode_limits_and_missing_profiles_stay_local_for_both_roles() {
        for role in [Role::Initiator, Role::Responder] {
            for error in [
                ae_tx::Error::ResourceLimit,
                ae_tx::Error::Object(ae_codec::object::ObjectError::Rlp(
                    ae_codec::rlp::DecodeError::ResourceLimit,
                )),
                ae_tx::Error::StateTransport(ae_state::transport::Error::MissingAtomProfile(
                    b"missing".to_vec(),
                )),
            ] {
                for failure in [Failure::Update(error.clone()), Failure::Transaction(error)] {
                    assert_eq!(
                        Driver::peer_funding_reason(role, &AsyncError::Protocol(failure)),
                        client::ExitReason::Local("service_failure".into())
                    );
                }
            }
        }
    }
}
