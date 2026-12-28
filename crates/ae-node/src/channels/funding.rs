// Owned funding backend, aesc_fsm safe_watched_action_report / watcher_request.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use super::{cache, execution, watch, watcher};
use crate::runtime;
use ae_channels::{
    codec,
    funding::{
        depth,
        exchange::{Exchange, Failure, Phase},
    },
    noise::session,
    opening::Strategy,
    timers,
};
use ae_storage::pool::{Submission, worker};
use ae_sync::chain;
use ae_types::Unsigned;
use std::{
    collections::VecDeque,
    sync::{Arc, Weak},
};
use tokio::time::{Instant, timeout_at};

#[derive(Debug)]
pub enum Error {
    Phase,
    Timeout,
    EventTimeout { state: String },
    Timer(timers::Error),
    Configuration,
    Capacity,
    Closed,
    Node(watch::Error),
    Pool(worker::Error),
    Watcher(watcher::Error),
    Depth(depth::Error),
    Exchange(Failure),
    Opening(Box<ae_channels::opening::Error>),
}

#[derive(Debug)]
pub enum CompletionError {
    Execution(execution::Error),
    Cache(cache::Error),
    Options(ae_channels::options::Error),
}

pub enum Event {
    PendingPeer(super::live::PeerEvent),
    Peer(session::Received),
    Chain(watcher::Notification),
    OwnLocked {
        channel: [u8; 32],
        transaction: ae_types::Hash256,
    },
}

// This owns backend work after client/peer signatures are authenticated by the
// exchange. Client authentication and pinned execution remain FSM inputs. A
// timeout or a dropped future retains an accepted pool ticket for the next call.
// No accepted transaction is automatically re-submitted to a new generation.
pub struct Funding {
    parent: runtime::Handle,
    importer: Weak<chain::Importer>,
    exchange: Exchange,
    cache: Option<cache::Lease>,
    // Native force progress can advance the live ledger before cache_state.
    // Keep the expected cache snapshot independent of that live ledger.
    pub(super) cached_base: Option<Arc<ae_execution::channels::state::State>>,
    broadcast: Option<worker::Ticket<Submission>>,
    submission: Option<Submission>,
    broadcast_failure: Option<worker::Error>,
    price: Option<worker::Ticket<worker::accounts::Retained<Unsigned>>>,
    minimum_depth: Option<Unsigned>,
    watcher: Option<watcher::Client>,
    registered: bool,
    pending_chain: Option<watcher::Notification>,
    pub(super) depth_state: ae_channels::assume_depth::State,
    assumed: Option<watcher::Notification>,
    early_locks: VecDeque<session::Received>,
    timeouts: timers::Policy,
    clock: timers::Clock,
    expired: Option<String>,
    service_owns_locks: bool,
}
pub(super) struct Restored {
    pub exchange: Exchange,
    pub cache: cache::Lease,
    pub cached_base: Arc<ae_execution::channels::state::State>,
    pub watcher: watcher::Client,
    pub timeouts: timers::Policy,
}

impl runtime::Handle {
    pub fn fund_channel(&self, exchange: Exchange) -> Result<Funding, Error> {
        self.fund_channel_with_timeouts(exchange, timers::Policy::default())
    }
    pub fn fund_channel_with_timeouts(
        &self,
        exchange: Exchange,
        timeouts: timers::Policy,
    ) -> Result<Funding, Error> {
        self.fund_channel_retained(&mut Some(exchange), timeouts)
    }
    pub(super) fn fund_channel_retained(
        &self,
        exchange: &mut Option<Exchange>,
        timeouts: timers::Policy,
    ) -> Result<Funding, Error> {
        if !matches!(
            exchange.as_ref().ok_or(Error::Phase)?.phase(),
            Phase::AwaitingBroadcast | Phase::AwaitingWatch
        ) {
            return Err(Error::Phase);
        }
        let parent = self.clone().without_http();
        let importer = Arc::downgrade(
            &parent
                .importer()
                .ok_or(Error::Node(watch::Error::Unavailable))?,
        );
        watch::live(&parent, &importer).map_err(Error::Node)?;
        Ok(Funding {
            parent,
            importer,
            exchange: exchange.take().expect("validated exchange"),
            cache: None,
            cached_base: None,
            broadcast: None,
            submission: None,
            broadcast_failure: None,
            price: None,
            minimum_depth: None,
            watcher: None,
            registered: false,
            pending_chain: None,
            depth_state: Default::default(),
            assumed: None,
            early_locks: VecDeque::new(),
            timeouts,
            clock: timers::Clock::default(),
            expired: None,
            service_owns_locks: false,
        })
    }
}

impl Funding {
    pub(super) fn into_live(self) -> super::live::Channel {
        let open = self.exchange.into_open().unwrap_or_else(|_| {
            panic!("funding must complete before transferring the live channel")
        });
        super::live::Channel {
            retiring: None,
            reaccept: Default::default(),
            parent: self.parent,
            importer: self.importer,
            id: open.channel,
            negotiation: open.negotiation,
            role: open.transport.role(),
            transport: Some(open.transport),
            cache: self.cache.expect("completed funding owns cache"),
            cached_base: self.cached_base,
            watcher: self.watcher,
            pending_chain: self.pending_chain,
            depth_state: self.depth_state,
            frames: open.postponed,
            early_frames: self.early_locks,
            timeouts: self.timeouts,
            pending: None,
        }
    }
    // Called after the reconnect owner has validated the peer, installed its
    // actual continuous watcher and published the initial live cache state.
    pub(super) fn reestablished(
        parent: &runtime::Handle,
        restored: Restored,
    ) -> Result<Self, Error> {
        if restored.exchange.phase() != Phase::Open || !restored.cache.belongs_to(parent) {
            return Err(Error::Phase);
        }
        let parent = parent.clone().without_http();
        let importer = Arc::downgrade(&parent.importer().ok_or(Error::Closed)?);
        watch::live(&parent, &importer).map_err(Error::Node)?;
        Ok(Self {
            parent,
            importer,
            exchange: restored.exchange,
            cache: Some(restored.cache),
            cached_base: Some(restored.cached_base),
            watcher: Some(restored.watcher),
            timeouts: restored.timeouts,
            registered: true,
            broadcast: None,
            submission: None,
            broadcast_failure: None,
            price: None,
            minimum_depth: None,
            pending_chain: None,
            depth_state: Default::default(),
            assumed: None,
            early_locks: VecDeque::new(),
            clock: timers::Clock::default(),
            expired: None,
            service_owns_locks: false,
        })
    }
    pub fn cache(&self) -> Option<&cache::Lease> {
        self.cache.as_ref()
    }
    pub async fn complete_locked(
        &mut self,
        temporary: &[u8],
        channel: &[u8],
        token: cache::Token,
        options: cache::Options,
        limits: execution::Limits,
        deadline: Instant,
    ) -> Result<(), ae_channels::funding::exchange::AsyncError<CompletionError>> {
        use ae_channels::funding::exchange::AsyncError;
        if self.expired.is_some() {
            return Err(AsyncError::Protocol(Failure::WrongPhase));
        }
        let weight = execution::preflight(&self.exchange, temporary, channel, limits).map_err(
            |e| match e {
                AsyncError::Protocol(e) => AsyncError::Protocol(e),
                AsyncError::Authentication(e) => {
                    AsyncError::Authentication(CompletionError::Execution(e))
                }
                AsyncError::Validation(e) => AsyncError::Validation(CompletionError::Execution(e)),
                AsyncError::Execution(e) => AsyncError::Execution(CompletionError::Execution(e)),
            },
        )?;
        watch::live(&self.parent, &self.importer).map_err(|e| {
            AsyncError::Execution(CompletionError::Execution(execution::Error::Node(e)))
        })?;
        let opening = self.exchange.opening();
        let terms = opening.negotiation().parameters();
        let account = match opening.role() {
            ae_channels::noise::Role::Initiator => terms.initiator,
            ae_channels::noise::Role::Responder => terms.responder,
        };
        let id = cache::Id {
            channel: self.exchange.channel().expect("checked funding channel"),
            account: ae_types::AccountPublicKey(account),
        };
        let genesis = *opening.negotiation().chain_hash();
        cache::bounded_options(&options)
            .map_err(|e| AsyncError::Execution(CompletionError::Cache(e)))?;
        let report = ae_channels::client::Policy::from_cache(&options, opening.role())
            .map_err(|e| AsyncError::Execution(CompletionError::Options(e.into())))?;
        let options =
            ae_channels::options::Cached::from_opening(opening, self.timeouts.clone(), report)
                .encode()
                .map_err(|e| AsyncError::Execution(CompletionError::Options(e)))?;
        let mut lease = None;
        let mut cached_base = None;
        let parent = &self.parent;
        self.exchange
            .receive_locked_shared_with(temporary, channel, |input| async {
                let state = Arc::new(
                    parent
                        .execute_channel_locked(genesis, input, limits, weight, deadline)
                        .await
                        .map_err(CompletionError::Execution)?,
                );
                lease = Some(
                    parent
                        .cache_channel(id, state.clone(), options, token, deadline)
                        .await
                        .map_err(CompletionError::Cache)?,
                );
                cached_base = Some(state.clone());
                Ok(state)
            })
            .await?;
        self.cache = lease;
        self.cached_base = cached_base;
        Ok(())
    }
    pub fn exchange(&self) -> &Exchange {
        &self.exchange
    }
    pub fn exchange_mut(&mut self) -> &mut Exchange {
        &mut self.exchange
    }
    pub fn submission(&self) -> Option<&Submission> {
        self.submission.as_ref()
    }
    pub fn minimum_depth(&self) -> Option<&Unsigned> {
        self.minimum_depth.as_ref()
    }
    pub fn watcher(&mut self) -> Option<&mut watcher::Client> {
        self.watcher.as_mut()
    }
    pub fn event_deadline(&self) -> Option<Instant> {
        self.clock.deadline()
    }
    pub(super) fn client_event(&mut self) -> Result<(), Error> {
        self.clock.on_event();
        self.arm_timer()
    }
    pub(super) fn delegate_locks_to_service(&mut self) {
        self.service_owns_locks = true;
    }
    pub(super) fn has_assumed_depth(&self) -> bool {
        self.assumed.is_some()
    }
    pub(super) fn assume_minimum_depth(
        &mut self,
        hash: ae_types::Hash256,
    ) -> Result<ae_channels::assume_depth::Action, Error> {
        if self.assumed.is_some() {
            return Err(Error::Phase);
        }
        let phase = match self.exchange.phase() {
            Phase::AwaitingLocked => "awaiting_locked",
            Phase::Signed => "signed",
            Phase::Closed => "channel_closed",
            _ => return Err(Error::Phase),
        };
        let channel = self.exchange.channel().ok_or(Error::Phase)?;
        let action = self.depth_state.assume(phase, hash);
        if let ae_channels::assume_depth::Action::Inject(watch) = action {
            self.assumed = Some(watcher::Notification::MinimumDepth {
                channel,
                transaction: Some(watch.transaction),
                tag: watch.tag.name().into(),
            });
        }
        Ok(action)
    }
    fn take_depth_event(&mut self) {
        if self.assumed.is_some() {
            self.assumed = None;
        } else {
            self.pending_chain = None;
        }
        self.depth_state.clear_watch();
    }
    pub(super) fn complete_own_locked(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        let Some(watcher::Notification::MinimumDepth {
            channel,
            transaction: Some(transaction),
            tag,
        }) = self.assumed.as_ref().or(self.pending_chain.as_ref())
        else {
            return Err(Error::Phase);
        };
        if tag != "funding"
            || !self
                .exchange
                .minimum_depth(*channel, *transaction, deadline)
                .map_err(Error::Exchange)?
        {
            return Err(Error::Phase);
        }
        self.take_depth_event();
        Ok(())
    }

    pub(super) fn arm_timer(&mut self) -> Result<(), Error> {
        let state = match self.exchange.phase() {
            Phase::AwaitingLocked => "awaiting_locked",
            Phase::Signed => "signed",
            Phase::Closed => "channel_closed",
            Phase::Open => "open",
            _ => return Err(Error::Phase),
        };
        if self.clock.state() != Some(state) {
            self.clock
                .arm(self.timeouts.action(state).map_err(Error::Timer)?)
                .map_err(Error::Timer)?;
        }
        Ok(())
    }

    fn expire(&mut self, state: String) -> Error {
        self.expired = Some(state.clone());
        Error::EventTimeout { state }
    }

    fn peer_event(&mut self, message: session::Received) -> Result<Option<Event>, Error> {
        self.clock.on_event();
        // The funding service postpones locks in the same inbox as local
        // calls. A separate queue here would move every call ahead of its
        // lock on replay. Standalone funding owns its own postponed frames.
        if !self.service_owns_locks
            && self.exchange.phase() == Phase::AwaitingLocked
            && matches!(message.message(), Ok(codec::Message::FundingLocked { .. }))
        {
            if self.early_locks.len() == 32 {
                return Err(Error::Capacity);
            }
            self.early_locks.push_back(message);
            // Native postpone returns keep_state with a freshly armed timer.
            self.arm_timer()?;
            Ok(None)
        } else {
            // The external callback may change the exchange phase. Rearm
            // after it returns, on the next call, not during callback work.
            Ok(Some(Event::Peer(message)))
        }
    }

    fn check(&self, deadline: Instant) -> Result<(), Error> {
        if let Some(state) = &self.expired {
            return Err(Error::EventTimeout {
                state: state.clone(),
            });
        }
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        Ok(())
    }
    pub(super) fn pool(&self) -> Result<worker::Client, Error> {
        self.parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .map(|p| p.client)
            .ok_or(Error::Node(watch::Error::Unavailable))
    }

    pub(super) async fn broadcast(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        if self.exchange.phase() == Phase::AwaitingBroadcast {
            if let Some(error) = &self.broadcast_failure {
                return Err(Error::Pool(error.clone()));
            }
            if self.broadcast.is_none() {
                let signed = self
                    .exchange
                    .pending()
                    .ok_or(Error::Phase)?
                    .signed()
                    .clone();
                self.broadcast = Some(
                    self.pool()?
                        .push(Arc::new(signed), ae_mempool::pool::Event::Created, false)
                        .map_err(Error::Pool)?,
                );
            }
            let result = timeout_at(deadline, self.broadcast.as_mut().expect("retained ticket"))
                .await
                .map_err(|_| Error::Timeout)?;
            self.broadcast = None;
            match result {
                Ok(result) => self.submission = Some(result),
                Err(error) => {
                    // A lost accepted reply is not evidence of non-commit.
                    self.broadcast_failure = Some(error.clone());
                    return Err(Error::Pool(error));
                }
            }
            // A completed pool result is recorded before any further await.
            self.exchange
                .broadcast_accepted()
                .map_err(Error::Exchange)?;
        }
        Ok(())
    }
    pub async fn advance(&mut self, deadline: Instant) -> Result<(), Error> {
        self.prepare_watch(deadline).await?;
        self.complete_watch(deadline)?;
        self.arm_timer()
    }
    async fn transaction_depth(
        &mut self,
        fee: &Unsigned,
        deadline: Instant,
    ) -> Result<Unsigned, Error> {
        let depth = self
            .exchange
            .opening()
            .negotiation()
            .depth()
            .ok_or(Error::Configuration)?;
        let price = if depth.strategy == Strategy::Plain {
            0.into()
        } else {
            if self.price.is_none() {
                self.price = Some(
                    self.pool()?
                        .bounded_miner_gas_price(4096)
                        .map_err(Error::Pool)?,
                );
            }
            let result = timeout_at(deadline, self.price.as_mut().expect("retained price query"))
                .await
                .map_err(|_| Error::Timeout)?;
            self.price = None;
            result.map_err(Error::Pool)?.value
        };
        depth::minimum(depth, fee, &price).map_err(Error::Depth)
    }

    pub(super) fn resume_closed_timeout(&mut self) -> Result<(), Error> {
        if self.exchange.phase() != Phase::Closed {
            return Err(Error::Phase);
        }
        self.expired = None;
        self.client_event()
    }

    pub(super) fn closed_hash(&self) -> Option<ae_types::Hash256> {
        self.depth_state
            .watch()
            .filter(|watch| watch.tag == ae_channels::assume_depth::Tag::Closed)
            .map(|watch| watch.transaction)
    }

    pub(super) fn confirms_close(
        &self,
        channel: [u8; 32],
        transaction: Option<ae_types::Hash256>,
        tag: &str,
    ) -> bool {
        use ae_channels::lifecycle::{self, ClosedEvent, Stop};
        self.closed_hash().is_some_and(|expected| {
            lifecycle::closed_depth(
                expected,
                transaction,
                self.exchange.channel() == Some(channel),
                tag,
            ) == ClosedEvent::Stop(Stop::ClosedConfirmed)
        })
    }

    // Snapshot watches are independent. A close watch instead supersedes
    // funding, but leaves its physical watcher request alive for late casts.
    pub(super) async fn watch_closed(
        &mut self,
        signed: &ae_execution::channels::state::Signed,
        deadline: Instant,
    ) -> Result<(), Error> {
        use ae_channels::assume_depth::{Tag, Watch};
        self.watch_transaction(signed, Tag::Closed.name(), deadline)
            .await?;
        self.exchange
            .close_watch_installed()
            .map_err(Error::Exchange)?;
        self.depth_state.set_watch(Watch {
            tag: Tag::Closed,
            transaction: signed.hash(),
        });
        Ok(())
    }

    pub(super) async fn watch_snapshot(
        &mut self,
        signed: &ae_execution::channels::state::Signed,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.watch_transaction(signed, "snapshot_solo", deadline)
            .await
    }

    async fn watch_transaction(
        &mut self,
        signed: &ae_execution::channels::state::Signed,
        tag: &'static str,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check(deadline)?;
        let channel = self.exchange.channel().ok_or(Error::Phase)?;
        let minimum_depth = self
            .transaction_depth(signed.transaction().view().fee(), deadline)
            .await?;
        self.check(deadline)?;
        self.watcher
            .as_ref()
            .ok_or(Error::Phase)?
            .request(
                channel,
                watcher::Request::Transaction {
                    transaction: signed.hash(),
                    minimum_depth,
                    tag: tag.into(),
                },
                deadline,
            )
            .await
            .map_err(Error::Watcher)?;
        Ok(())
    }

    // Keep watcher acknowledgement separate from synchronous publication so
    // the client owner can reserve native signature/send history in between.
    pub(super) async fn prepare_watch(&mut self, deadline: Instant) -> Result<(), Error> {
        self.broadcast(deadline).await?;
        if self.exchange.phase() != Phase::AwaitingWatch {
            return if matches!(
                self.exchange.phase(),
                Phase::AwaitingLocked | Phase::Signed | Phase::Closed | Phase::Open
            ) {
                self.arm_timer()
            } else {
                Err(Error::Phase)
            };
        }
        self.check(deadline)?;
        if self.minimum_depth.is_none() {
            let fee = self
                .exchange
                .pending()
                .ok_or(Error::Phase)?
                .signed()
                .transaction()
                .view()
                .fee()
                .clone();
            self.minimum_depth = Some(self.transaction_depth(&fee, deadline).await?);
        }
        self.check(deadline)?;
        if self.watcher.is_none() {
            self.watcher = Some(
                self.parent
                    .watch_channels(deadline)
                    .await
                    .map_err(Error::Watcher)?,
            );
        }
        if !self.registered {
            let channel = self.exchange.channel().ok_or(Error::Phase)?;
            let transaction = self.exchange.pending().ok_or(Error::Phase)?.signed().hash();
            self.watcher
                .as_mut()
                .expect("owned watcher")
                .register_requests(
                    channel,
                    vec![
                        watcher::Request::Watch,
                        watcher::Request::Transaction {
                            transaction,
                            minimum_depth: self
                                .minimum_depth
                                .as_ref()
                                .expect("depth policy")
                                .clone(),
                            tag: "funding".into(),
                        },
                    ],
                    deadline,
                )
                .await
                .map_err(Error::Watcher)?;
            self.registered = true;
            self.depth_state
                .set_watch(ae_channels::assume_depth::Watch {
                    tag: ae_channels::assume_depth::Tag::Funding,
                    transaction,
                });
        }
        Ok(())
    }
    pub(super) fn complete_watch(&mut self, deadline: Instant) -> Result<(), Error> {
        if self.exchange.phase() == Phase::AwaitingWatch {
            self.check(deadline)?;
            // A failed post retries without registering twice.
            self.exchange
                .watch_installed(deadline)
                .map_err(Error::Exchange)?;
        }
        Ok(())
    }

    pub async fn next(&mut self, deadline: Instant) -> Result<Event, Error> {
        self.advance(deadline).await?;
        loop {
            self.check(deadline)?;
            if self.assumed.is_none()
                && self.exchange.phase() != Phase::AwaitingLocked
                && let Some(message) = self.early_locks.pop_front()
            {
                self.clock.on_event();
                return Ok(Event::Peer(message));
            }
            if self.assumed.is_some() || self.pending_chain.is_some() {
                self.clock.on_event();
            }
            if self.exchange.phase() == Phase::Closed
                && let Some(notification) = self.assumed.take()
            {
                return Ok(Event::Chain(notification));
            }
            if let Some(notification) = self.assumed.as_ref().or(self.pending_chain.as_ref()) {
                if self.service_owns_locks
                    && self.exchange.phase() == Phase::AwaitingLocked
                    && let watcher::Notification::MinimumDepth {
                        channel,
                        transaction: Some(transaction),
                        tag,
                    } = notification
                    && tag == "funding"
                    && self
                        .exchange
                        .pending()
                        .is_some_and(|p| p.signed().hash() == *transaction)
                {
                    return Ok(Event::OwnLocked {
                        channel: *channel,
                        transaction: *transaction,
                    });
                }
                if let watcher::Notification::MinimumDepth {
                    channel,
                    transaction: Some(transaction),
                    tag,
                } = notification
                    && tag == "funding"
                    && self
                        .exchange
                        .minimum_depth(*channel, *transaction, deadline)
                        .map_err(Error::Exchange)?
                {
                    let event = Event::OwnLocked {
                        channel: *channel,
                        transaction: *transaction,
                    };
                    self.take_depth_event();
                    return Ok(event);
                }
                return Ok(Event::Chain(
                    self.pending_chain.take().expect("retained callback"),
                ));
            }
            if let Some(message) = self.exchange.take_postponed() {
                if let Some(event) = self.peer_event(message)? {
                    return Ok(event);
                }
                continue;
            }
            // OTP runs queued internal/postponed events before a zero timer,
            // and a zero timer before receiving an external mailbox message.
            if let Some(state) = self.clock.zero() {
                return Err(self.expire(state.into()));
            }
            let watcher = self.watcher.as_mut().ok_or(Error::Phase)?;
            tokio::select! {
                state = self.clock.wait() => {
                    let state = state.to_owned();
                    return Err(self.expire(state));
                }
                notification = watcher.recv(deadline) => {
                    // A local wait deadline is not a consumed FSM event.
                    self.pending_chain = Some(notification.map_err(Error::Watcher)?);
                    self.clock.on_event();
                }
                message = self.exchange.receive() => {
                    let message = message.ok_or(Error::Closed)?;
                    if let Some(event) = self.peer_event(message)? {
                        return Ok(event);
                    }
                }
            }
        }
    }

    pub async fn shutdown(self) {
        // Drop callback ownership before waiting for the Noise session to retire.
        let Self {
            exchange,
            watcher,
            cache,
            parent,
            ..
        } = self;
        drop(watcher);
        drop(cache);
        parent
            .retire_channel_transport(exchange.begin_shutdown())
            .await;
    }
}
