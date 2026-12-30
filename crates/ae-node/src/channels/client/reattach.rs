// aesc_fsm handle_call(reconnect_client), fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
static NEXT_CLIENT: AtomicU64 = AtomicU64::new(1);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientId(u64);
impl ClientId {
    fn next() -> Result<Self, Error> {
        NEXT_CLIENT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map(Self)
            .map_err(|_| Error::Capacity)
    }
}
// The transport owns Receiver before issuing the reconnect call, just as the
// native caller process exists before gen_statem:call. A timed-out receipt does
// not destroy an accepted client, and rejected endpoints remain retryable.
#[derive(Clone)]
pub struct Attachment {
    id: ClientId,
    pub(super) sender: mpsc::Sender<Received>,
}
impl Attachment {
    pub fn new() -> Result<(Self, Receiver), Error> {
        Self::with_capacity(MAILBOX)
    }
    pub(super) fn with_capacity(slots: usize) -> Result<(Self, Receiver), Error> {
        let id = ClientId::next()?;
        let (sender, receiver) = mpsc::channel(slots);
        Ok((Self { id, sender }, Receiver(receiver, id)))
    }
    pub fn id(&self) -> ClientId {
        self.id
    }
}
impl std::fmt::Debug for Attachment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Attachment").field(&self.id).finish()
    }
}
#[derive(Debug, Clone)]
pub struct Reattachment {
    pub client: ClientId,
    token: cache::Token,
}
impl PartialEq for Reattachment {
    fn eq(&self, other: &Self) -> bool {
        self.client == other.client && self.token.matches(&other.token)
    }
}
impl Eq for Reattachment {}
impl Session {
    pub fn client_id(&self) -> Option<ClientId> {
        self.connected.then_some(self.client_id)
    }
    pub(in crate::channels) async fn reattach(
        &mut self,
        phase: &str,
        owner: Option<&cache::Lease>,
        attachment: Attachment,
        token: cache::Token,
        deadline: Instant,
    ) -> Result<(), Error> {
        let owner = owner.filter(|owner| self.bound_to(owner));
        self.reattach_with(
            phase,
            attachment,
            token,
            deadline,
            move |token| async move {
                owner
                    .ok_or(Error::Binding)?
                    .authenticate(token, deadline)
                    .await
                    .map_err(Error::Cache)
            },
        )
        .await
    }
    async fn reattach_with<F: std::future::Future<Output = Result<bool, Error>>>(
        &mut self,
        phase: &str,
        attachment: Attachment,
        token: cache::Token,
        deadline: Instant,
        authenticate: impl FnOnce(cache::Token) -> F,
    ) -> Result<(), Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if phase == "awaiting_open" {
            return Err(Error::NotReady);
        }
        self.check_owner()?;
        if !self.connected {
            let log = self.prepare_reattachment(Reattachment {
                client: attachment.id,
                token: token.clone(),
            })?;
            self.commit_history(log);
        }
        let authenticated = if let Some(expected) = &self.token {
            expected.matches(&token)
        } else {
            authenticate(token.clone()).await?
        };
        // Native authentication precedes the existing-client error. This identity
        // may authorize transport takeover only after token validation succeeds.
        if !authenticated {
            return Err(Error::Authentication);
        }
        if self.connected {
            return Err(Error::ExistingClient(self.client_id));
        }
        let prepared = core::prepare(
            self.policy.flags.enabled("info"),
            true,
            Report::decorate(
                "info".into(),
                Payload::FsmUp(token),
                None,
                self.channel,
                false,
                self.token.as_ref(),
            ),
        );
        let mut logged = None;
        if let Some(report) = prepared.report {
            let weight = report.info.bytes() + report.tag.len() + 256;
            let report = Arc::new(report);
            logged = Some(self.prepare_reattachment_report(report.clone(), weight)?);
            let bytes = timeout_at(
                deadline,
                self.bytes.clone().acquire_many_owned(weight as u32),
            )
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Closed)?;
            let slot = timeout_at(deadline, attachment.sender.clone().reserve_owned())
                .await
                .map_err(|_| Error::Timeout)?;
            self.check_owner()?;
            // A dead native PID still accepts monitoring and logging; its DOWN
            // is handled next. A closed candidate likewise remains observable.
            if let Ok(slot) = slot {
                slot.send(Received {
                    message: report,
                    _bytes: bytes,
                });
            }
        }
        self.check_owner()?;
        // Owned permits also hold the original sender. Release them at
        // the same commit point as the old endpoint.
        self.funding_exit = Box::default();
        self.sender = attachment.sender;
        self.client_id = attachment.id;
        self.connected = true;
        if let Some(log) = logged {
            self.commit_history(log);
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests;
