// sc_ws_handler startup lookups, derive_reconnect_opts and recovery, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{cache, client, registry, restore, update_service};
use crate::runtime;
use ae_chain::channel;
use ae_channels::{jsonrpc, noise::Role, options::Value, startup as core};
use ae_sync::chain::{self, query::ReadCredits};
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, Sign};
use std::{
    future::Future,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::time::{Instant, sleep_until, timeout_at};

pub mod fresh;
mod ownership;
pub mod returning;

#[derive(Debug)]
pub enum Fault<E> {
    Admission(E),
    Unavailable,
    Timeout,
    Importer(chain::Error),
    Registry(registry::Error),
    Read(channel::Error),
}
pub type Error<E> = core::PrepareError<Fault<E>>;

pub enum Target {
    Fresh,
    Live {
        channel: [u8; 32],
        actor: registry::Found,
    },
    Cached(cache::Id),
}
impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fresh => f.write_str("Fresh"),
            Self::Live { channel, actor } => f
                .debug_struct("Live")
                .field("channel", channel)
                .field("actor", &actor.id)
                .finish(),
            Self::Cached(id) => f.debug_tuple("Cached").field(id).finish(),
        }
    }
}

// Hold this through FSM initialization, not just query parsing. Dropping it on
// error/cancellation returns the caller's admission lease and chain-read credits.
// It never owns a running channel actor: the node retains that separately.
pub struct Prepared<L> {
    parsed: core::Prepared,
    target: Target,
    parent: runtime::Handle,
    importer: Weak<chain::Importer>,
    _admission: L,
    _reads: Option<ReadCredits>,
}
impl<L> std::fmt::Debug for Prepared<L> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Prepared")
            .field("parsed", &self.parsed)
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}
impl<L> Prepared<L> {
    pub(crate) fn refresh_returning(&mut self) -> Result<(), UseError> {
        if !self.is_current() {
            return Err(UseError::Unavailable);
        }
        let channel = match &self.target {
            Target::Fresh => return Ok(()),
            Target::Live { channel, .. } => *channel,
            Target::Cached(id) => id.channel,
        };
        match self
            .parent
            .channel_owner_by_role(channel, self.parsed.handler.role)
            .map_err(UseError::Registry)?
        {
            Some(actor) => self.target = Target::Live { channel, actor },
            None if matches!(self.target, Target::Live { .. }) => {
                let name = match self.parsed.handler.role {
                    Role::Initiator => "initiator",
                    Role::Responder => "responder",
                };
                let Some(Value::Binary(account)) = self.parsed.options.get(name) else {
                    // A live lookup never supplied the account needed for
                    // cached startup. The reconnect lost its original owner.
                    return Err(UseError::Command(update_service::CommandError::Closed));
                };
                let account = account
                    .as_slice()
                    .try_into()
                    .map_err(|_| UseError::Unavailable)?;
                self.target = Target::Cached(cache::Id {
                    channel,
                    account: AccountPublicKey(account),
                });
            }
            None => (),
        }
        Ok(())
    }
    pub(crate) fn resident(&self) -> Result<registry::Resident, UseError> {
        let Target::Live { actor, .. } = &self.target else {
            return Err(UseError::Route);
        };
        self.parent
            .information
            .channel_registry
            .resident(actor.id)
            .map_err(UseError::Registry)?
            .ok_or(UseError::Command(update_service::CommandError::Closed))
    }
    pub fn parsed(&self) -> &core::Prepared {
        &self.parsed
    }
    pub fn target(&self) -> &Target {
        &self.target
    }
    pub fn is_current(&self) -> bool {
        current(&self.parent, &self.importer).is_some()
    }
    // Authentication and existing-client checks still execute in the live actor.
    // The caller retains this startup guard until the returned ticket completes.
    pub fn reconnect_client(
        &self,
        attachment: client::Attachment,
        deadline: Instant,
    ) -> Result<update_service::Ticket, UseError> {
        if !self.is_current() {
            return Err(UseError::Unavailable);
        }
        let Target::Live { actor, .. } = &self.target else {
            return Err(UseError::Route);
        };
        actor
            .commands
            .reconnect_client(
                attachment,
                self.parsed
                    .token
                    .as_ref()
                    .expect("existing startup token")
                    .clone(),
                deadline,
            )
            .map_err(UseError::Command)
    }
    pub async fn restore(
        &self,
        deadline: Instant,
    ) -> Result<(restore::Restored, client::Receiver), UseError> {
        if !self.is_current() {
            return Err(UseError::Unavailable);
        }
        let Target::Cached(id) = self.target else {
            return Err(UseError::Route);
        };
        let restored = self
            .parent
            .restore_channel_session(
                id,
                self.parsed
                    .token
                    .as_ref()
                    .expect("existing startup token")
                    .clone(),
                deadline,
            )
            .await
            .map_err(UseError::Restore)?;
        if !self.is_current() {
            return Err(UseError::Unavailable);
        }
        Ok(restored)
    }
}
#[derive(Debug)]
pub enum UseError {
    Unavailable,
    Route,
    Command(update_service::CommandError),
    Restore(restore::Error),
    Registry(registry::Error),
}

fn current(
    parent: &runtime::Handle,
    expected: &Weak<chain::Importer>,
) -> Option<Arc<chain::Importer>> {
    // request_shutdown closes this registry synchronously, before a worker's
    // asynchronously published readiness status necessarily changes.
    if !parent.information.channel_registry.is_open() || !parent.channel_work_ready() {
        return None;
    }
    let expected = expected.upgrade()?;
    parent
        .importer()
        .filter(|live| Arc::ptr_eq(live, &expected))
}
// Explicit caller deadlines include admission. A configured WebSocket waits
// under sc_ws_handlers policy, then starts its operation timeout.
pub(super) enum StartupDeadline {
    Fixed(Instant),
    AfterQueue(Duration),
}

struct Context<'a, A, L> {
    deadline: Instant,
    after_queue: Option<Duration>,
    parent: &'a runtime::Handle,
    importer: Weak<chain::Importer>,
    ask: Option<A>,
    admission: Option<L>,
    found: Option<registry::Found>,
    reads: Option<ReadCredits>,
}
impl<A, L> Context<'_, A, L> {
    fn live<E>(&self) -> Result<Arc<chain::Importer>, Fault<E>> {
        current(self.parent, &self.importer).ok_or(Fault::Unavailable)
    }
}
impl<A, F, L, E> core::Context for Context<'_, A, L>
where
    A: FnOnce() -> F + Send,
    F: Future<Output = Result<Option<L>, E>> + Send,
    L: Send,
    E: Send,
{
    type Fault = Fault<E>;
    async fn admit(&mut self) -> Result<bool, Self::Fault> {
        self.live()?;
        let request = self.ask.take().expect("one native jobs ask")();
        self.admission = match self.after_queue {
            Some(timeout) => {
                let result = request.await.map_err(Fault::Admission)?;
                self.deadline = Instant::now().checked_add(timeout).ok_or(Fault::Timeout)?;
                result
            }
            None => timeout_at(self.deadline, request)
                .await
                .map_err(|_| Fault::Timeout)?
                .map_err(Fault::Admission)?,
        };
        self.live()?;
        Ok(self.admission.is_some())
    }
    async fn running(&mut self, channel: [u8; 32], role: Role) -> Result<bool, Self::Fault> {
        self.live()?;
        self.found = self
            .parent
            .channel_owner_by_role(channel, role)
            .map_err(Fault::Registry)?;
        Ok(self.found.is_some())
    }
    async fn channel(
        &mut self,
        channel: [u8; 32],
    ) -> Result<Result<core::Channel, jsonrpc::Error>, Self::Fault> {
        let importer = self.live()?;
        // Conversion may coexist with the reader's bounded channel object.
        let ticket = importer
            .channel_query(8 << 20)
            .map_err(Fault::Importer)?
            .submit(channel, |result| result.map(metadata))
            .map_err(Fault::Importer)?;
        let reply = timeout_at(self.deadline, ticket.wait_retained())
            .await
            .map_err(|_| Fault::Timeout)?
            .map_err(Fault::Importer)?;
        self.live()?;
        self.reads = Some(reply.credits);
        match reply.value {
            Ok(channel) => Ok(Ok(channel)),
            Err(channel::Error::NotPresent) => Ok(Err(jsonrpc::Error::atom("not_found"))),
            Err(channel::Error::NoStateTrees) => Ok(Err(jsonrpc::Error::atom("no_state_trees"))),
            Err(error) => Err(Fault::Read(error)),
        }
    }
}
fn metadata(channel: channel::Channel) -> core::Channel {
    fn integer(value: &Unsigned) -> BigInt {
        BigInt::from_bytes_be(Sign::Plus, value.as_bytes())
    }
    core::Channel {
        initiator: channel.initiator.0,
        responder: channel.responder.0,
        lock_period: integer(&channel.lock_period),
        channel_reserve: integer(&channel.channel_reserve),
        initiator_amount: integer(&channel.initiator_amount),
        responder_amount: integer(&channel.responder_amount),
    }
}
fn key(options: &ae_channels::options::Map, name: &str) -> [u8; 32] {
    let Value::Binary(key) = &options[name] else {
        unreachable!("validated startup key")
    };
    key.as_slice()
        .try_into()
        .expect("validated startup key width")
}
impl runtime::Handle {
    // The admission callback is invoked only at the native jobs:ask position.
    // Some(lease) admits, None is the native rejection, Err is a local fault.
    // This does not substitute a local semaphore for the native jobs policy.
    pub async fn prepare_channel_startup<A, F, L, E>(
        &self,
        params: &core::Params,
        ask: A,
        deadline: Instant,
    ) -> Result<Prepared<L>, Error<E>>
    where
        A: FnOnce() -> F + Send,
        F: Future<Output = Result<Option<L>, E>> + Send,
        L: Send,
        E: Send,
    {
        self.prepare_channel_startup_timed(params, ask, StartupDeadline::Fixed(deadline))
            .await
            .map(|(prepared, _)| prepared)
    }

    pub(super) async fn prepare_channel_startup_timed<A, F, L, E>(
        &self,
        params: &core::Params,
        ask: A,
        timing: StartupDeadline,
    ) -> Result<(Prepared<L>, Instant), Error<E>>
    where
        A: FnOnce() -> F + Send,
        F: Future<Output = Result<Option<L>, E>> + Send,
        L: Send,
        E: Send,
    {
        // Option lookup can run even if the protocol parameter is missing
        // and no job is requested. Keep that path bounded as well.
        let (deadline, after_queue) = match timing {
            StartupDeadline::Fixed(at) => (at, None),
            StartupDeadline::AfterQueue(timeout) => (
                Instant::now()
                    .checked_add(timeout)
                    .ok_or(Error::Context(Fault::Timeout))?,
                Some(timeout),
            ),
        };
        if deadline <= Instant::now() {
            return Err(Error::Context(Fault::Timeout));
        }
        let expected = self
            .importer()
            .map(|i| Arc::downgrade(&i))
            .unwrap_or_default();
        let mut context = Context {
            deadline,
            after_queue,
            parent: self,
            importer: expected.clone(),
            ask: Some(ask),
            admission: None,
            found: None,
            reads: None,
        };
        let mut observed = self.clone().without_http();
        let parsed = {
            let future = core::prepare(params, &mut context);
            tokio::pin!(future);
            loop {
                tokio::select! {
                    // Preserve immediate native parse errors without consulting
                    // node readiness when no runtime operation is requested.
                    biased;
                    result = &mut future => break result?,
                    changed = observed.changed() => {
                        if changed.is_err() || current(self, &expected).is_none() { return Err(Error::Context(Fault::Unavailable)); }
                    }
                }
            }
        };
        context.live().map_err(Error::Context)?;
        let target = if !parsed.options.contains_key("existing_channel_id") {
            Target::Fresh
        } else {
            let channel = key(&parsed.options, "existing_channel_id");
            match context.found.take() {
                Some(actor) => Target::Live { channel, actor },
                None => Target::Cached(cache::Id {
                    channel,
                    account: AccountPublicKey(key(
                        &parsed.options,
                        match parsed.handler.role {
                            Role::Initiator => "initiator",
                            Role::Responder => "responder",
                        },
                    )),
                }),
            }
        };
        Ok((
            Prepared {
                parsed,
                target,
                parent: self.clone().without_http(),
                importer: expected,
                _admission: context
                    .admission
                    .take()
                    .expect("successful handler admission"),
                _reads: context.reads.take(),
            },
            context.deadline,
        ))
    }
}
