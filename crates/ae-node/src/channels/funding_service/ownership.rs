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
    async fn peer_funding_exit(
        &mut self,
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
        let _ = self.reports.log_close_atom(reason);
        if matches!(reason, "bad_state_hash" | "not_create_tx") {
            let _ = self.info(reason).await;
            client::ExitReason::Atom("normal".into())
        } else {
            client::ExitReason::Atom(reason.into())
        }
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
                    Error::Authentication(error) => self.peer_funding_exit(error).await,
                    Error::Exchange(failure) => {
                        if let Some((reason, channel, sender)) = owned.rejected_lock(failure) {
                            // The terminal owner still holds the client and transport.
                            // Send once before terminate snapshots the close history.
                            let deadline = self.deadline();
                            let _ = client::PeerClose::new(reason)
                                .resume(&mut self.reports, &sender, &channel, deadline)
                                .await;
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
                if self.initialization.acknowledged() {
                    let _ = self.reports.terminate(reason, deadline).await;
                }
                owned.shutdown(&self.parent).await;
                Err(error)
            }
        }
    }
}
