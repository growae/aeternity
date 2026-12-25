mod bootstrap;
use super::*;
use crate::runtime;
use ae_chain::publication::Effect;
use ae_storage::{Database, events, pool::worker};
use ae_types::Hash256;
use std::{thread, time::Duration};

pub(crate) struct Owner {
    handle: Handle,
    bind: Option<mpsc::Sender<runtime::Handle>>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Owner {
    pub(crate) fn prepare(
        config: Config,
        database: Arc<Database>,
        permit: crate::configuration::updates::publication::Permit,
    ) -> Result<Self, Error> {
        config
            .settings
            .validate(config.clock.now())
            .map_err(Error::Configuration)?;
        let (controls, receiver) = mpsc::sync_channel(8);
        let (notify, observed) = watch::channel(());
        let handle = Handle {
            permit,
            controls,
            credits: Arc::new(AtomicUsize::new(0)),
            closing: Arc::new(AtomicBool::new(false)),
            gate: Arc::new(Mutex::new(())),
            state: Arc::new(Mutex::new(Status {
                running: true,
                settings: config.settings,
                ..Default::default()
            })),
            notify,
            observed,
        };
        let (bind, parent) = mpsc::channel::<runtime::Handle>();
        let state = handle.clone();
        let thread = thread::Builder::new()
            .name("ae-dev-mode".into())
            .spawn(move || {
                if let Ok(parent) = parent.recv() {
                    let mut engine = Engine {
                        policy: policy::Policy::new(config.settings),
                        clock: config.clock,
                        logging: config.logging,
                        database,
                        parent: parent.clone(),
                        state: state.clone(),
                        receiver,
                        pool: None,
                        events: None,
                        hashes: Vec::new(),
                        pending: None,
                        active: None,
                        bootstrap: false,
                        controls_first: true,
                        flushing: false,
                    };
                    let result =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| engine.run()))
                            .unwrap_or(Err(Error::WorkerPanicked));
                    if let Err(error) = result
                        && !(matches!(error, Error::Closed)
                            && (state.closing.load(Ordering::Acquire) || !parent.runtime_running()))
                    {
                        state.update(|s| s.failure = Some(error));
                        state.close();
                        parent.request_shutdown();
                    }
                    // An accepted command stays owned even if a later read fails.
                    // Parent shutdown makes its terminal receipt available. Never
                    // reconstruct or resubmit a command whose admission succeeded.
                    engine.drain();
                    // A terminal bootstrap failure can return immediately
                    // after consuming its ticket, before the loop publishes.
                    engine.publish();
                }
                state.close();
                state.update(|s| s.running = false);
            })
            .map_err(|_| Error::Unavailable)?;
        Ok(Self {
            handle,
            bind: Some(bind),
            thread: Some(thread),
        })
    }
    pub(crate) fn handle(&self) -> Handle {
        self.handle.clone()
    }
    pub(crate) fn bind(&mut self, parent: runtime::Handle) {
        let _ = self.bind.take().expect("bind once").send(parent);
    }
    fn joined(handle: &Handle, result: thread::Result<()>) -> Result<(), Error> {
        handle.update(|s| {
            s.joined = true;
            s.joining = false;
            s.running = false;
            if result.is_err() {
                s.failure = Some(Error::WorkerPanicked);
            }
        });
        handle.status().failure.map_or(Ok(()), Err)
    }
    pub(crate) async fn finish(mut self) -> Result<(), Error> {
        self.handle.close();
        self.bind.take();
        let Some(thread) = self.thread.take() else {
            return Ok(());
        };
        let handle = self.handle.clone();
        handle.update(|s| s.joining = true);
        // Once spawned, this actual join remains owned if its awaiting future
        // is cancelled; the worker retains its admitted receipt independently.
        tokio::task::spawn_blocking(move || Self::joined(&handle, thread.join()))
            .await
            .map_err(|_| Error::JoinFailed)?
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.handle.close();
        let unbound = self.bind.take().is_some();
        if let Some(thread) = self.thread.take() {
            if unbound {
                let _ = Self::joined(&self.handle, thread.join());
            } else {
                let handle = self.handle.clone();
                handle.update(|s| s.joining = true);
                if thread::Builder::new()
                    .name("ae-dev-mode-join".into())
                    .spawn(move || {
                        let _ = Self::joined(&handle, thread.join());
                    })
                    .is_err()
                {
                    // The worker still owns its command and close request. A
                    // failed reaper cannot truthfully publish joined=true.
                    self.handle.update(|s| {
                        s.joining = false;
                        s.failure = Some(Error::JoinFailed);
                    });
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Purpose {
    Bootstrap,
    Timer,
    Transactions,
    Enable,
    Direct,
}
struct Intent {
    command: Command,
    purpose: Purpose,
    response: Option<Response>,
}
enum Active {
    Command {
        ticket: service::Ticket,
        purpose: Purpose,
        response: Option<Response>,
    },
    Peek {
        ticket: worker::Ticket<Vec<Arc<ae_mempool::pool::Signed>>>,
        response: Response,
    },
}
struct Pool {
    client: worker::Client,
    cursor: worker::events::Cursor,
    generation: u64,
}
impl Pool {
    fn read(&self) -> Result<worker::events::Batch, Error> {
        // A panicked pool can have a committed operation without a published
        // feed event. A retained prefix does not prove complete continuity.
        if matches!(self.client.info().last_error, Some(worker::Error::Panicked)) {
            return Err(Error::Data("uncertain retired pool"));
        }
        self.client
            .events_after(&self.cursor, event_log::BATCH)
            .map_err(|error| match error {
                worker::events::ReadError::Lagged { missed, .. } => Error::FeedGap {
                    source: "pool",
                    missed,
                },
                _ => Error::Data("pool event feed"),
            })
    }
    fn next(
        &mut self,
        binding: &ae_sync::bindings::Admission,
        database: &Arc<Database>,
    ) -> Result<Option<worker::events::Batch>, Error> {
        if binding.is_closed() {
            return Err(Error::Closed);
        }
        let batch = self.read()?;
        if !batch.closed || !batch.events.is_empty() {
            return Ok(Some(batch));
        }
        // Closed is not joined. Retain this exact client's tail until its
        // owning supervisor has completed the real join, even while withdrawn.
        if !self.client.info().joined {
            return Ok(None);
        }
        let Some(next) = binding.event_subscription() else {
            return Ok(None);
        };
        if self.client.same_worker(&next.client) {
            return if next.generation == self.generation {
                Ok(None)
            } else {
                Err(Error::ChangedPool)
            };
        }
        let expected = self.generation.checked_add(1).ok_or(Error::ChangedPool)?;
        if next.generation != expected {
            return Err(Error::PoolGenerationGap {
                expected,
                actual: next.generation,
            });
        }
        if !binding.uses_database(database) || !next.client.uses_database(database) {
            return Err(Error::Data("pool binding"));
        }
        // Only the immediate successor is recoverable without an incarnation
        // history. Its original publication cursor detects retention loss;
        // current/oldest cursors would silently discard accepted events.
        self.client = next.client;
        self.cursor = next.after;
        self.generation = next.generation;
        self.read().map(Some)
    }
}
struct Events {
    reader: events::Reader,
    cursor: events::Cursor,
}
struct Engine {
    policy: policy::Policy,
    clock: Arc<dyn Clock>,
    logging: Option<crate::operational_log::Handle>,
    database: Arc<Database>,
    parent: runtime::Handle,
    state: Handle,
    receiver: mpsc::Receiver<Control>,
    pool: Option<Pool>,
    events: Option<Events>,
    hashes: Vec<Hash256>,
    pending: Option<Intent>,
    active: Option<Active>,
    bootstrap: bool,
    controls_first: bool,
    flushing: bool,
}
impl Engine {
    fn publish(&self) {
        let (key, micro) = self.policy.deadlines();
        self.state.update(|s| {
            s.settings = self.policy.settings;
            s.key_deadline = key;
            s.micro_deadline = micro;
            s.pending_hashes = self.hashes.len();
            s.command_in_flight = self.active.is_some();
        });
    }
    fn current_pool(&self) -> Option<worker::Client> {
        Some(self.parent.worker_bindings()?.admission.current()?.client)
    }
    fn initialize(&mut self) -> Result<bool, Error> {
        // Native init chooses bootstrap from the actual current height, not
        // from the consensus family. A nonzero HC/Cuckoo chain can keep this
        // app dormant; only an actual emission calls the unsupported callback.
        let ready = if let Some(pow) = self.parent.pow() {
            pow.status().ready
        } else if let Some(hyperchain) = self.parent.hyperchain() {
            hyperchain.status().ready
        } else {
            return Err(Error::Unavailable);
        };
        if !ready {
            return Ok(false);
        }
        let Some(subscription) = self
            .parent
            .worker_bindings()
            .and_then(|bindings| bindings.admission.event_subscription())
        else {
            return Ok(false);
        };
        let pool = subscription.client;
        if !pool.uses_database(&self.database) {
            return Err(Error::Data("pool binding"));
        }
        // Subscribe before the height query, as the native init does. Neither
        // cursor asks for historical delivery or scans the existing pool.
        let pool_cursor = pool.event_cursor();
        let reader = self.database.events();
        let cursor = reader.cursor();
        let view = self
            .database
            .view()
            .map_err(|_| Error::Data("initial chain view"))?;
        let tip = view.status().tip.ok_or(Error::Data("initial top"))?;
        let height = view
            .require_header(tip)
            .map_err(|_| Error::Data("initial header"))?
            .common()
            .height;
        self.pool = Some(Pool {
            client: pool,
            cursor: pool_cursor,
            generation: subscription.generation,
        });
        self.events = Some(Events { reader, cursor });
        self.bootstrap = height == 0;
        self.state.update(|s| s.initialized = true);
        Ok(true)
    }
    fn run(&mut self) -> Result<(), Error> {
        loop {
            if self.state.closing.load(Ordering::Acquire) {
                return Ok(());
            }
            if !self.parent.runtime_running() {
                return Ok(());
            }
            if self.pool.is_none() && !self.initialize()? {
                thread::sleep(Duration::from_millis(2));
                continue;
            }
            if self.active.is_some() {
                self.poll_active()?;
                self.publish();
                thread::sleep(Duration::from_millis(2));
                continue;
            }
            self.policy.deliver(self.clock.now())?;
            self.chain_events()?;
            if self.pending.is_some() {
                self.dispatch()?;
                self.publish();
                thread::sleep(Duration::from_millis(2));
                continue;
            }
            match self.state.active() {
                Ok(()) => (),
                Err(Error::Unavailable) => {
                    // Readiness is independent of publication activation.
                    self.read_only_controls();
                    self.publish();
                    thread::sleep(Duration::from_millis(2));
                    continue;
                }
                Err(Error::Closed) => return Ok(()),
                Err(error) => return Err(error),
            }
            if self.flushing {
                self.pool_events()?;
                if self.pending.is_some() {
                    self.dispatch()?;
                }
                self.publish();
                thread::sleep(Duration::from_millis(2));
                continue;
            }
            if self.bootstrap {
                self.bootstrap = false;
                self.pending = Some(Intent {
                    command: Command::Key,
                    purpose: Purpose::Bootstrap,
                    response: None,
                });
            } else {
                let controls_first = self.controls_first;
                self.controls_first = !self.controls_first;
                if controls_first {
                    self.control()?;
                }
                if self.pending.is_none() && self.active.is_none() {
                    if let Some(kind) = self.policy.tick() {
                        self.pending = Some(Intent {
                            command: match kind {
                                Kind::Key => Command::Key,
                                Kind::Micro => Command::Micro,
                            },
                            purpose: Purpose::Timer,
                            response: None,
                        });
                    } else {
                        self.pool_events()?;
                    }
                }
                if !controls_first && self.pending.is_none() && self.active.is_none() {
                    self.control()?;
                }
            }
            if self.pending.is_some() {
                self.dispatch()?;
            }
            self.publish();
            thread::sleep(Duration::from_millis(2));
        }
    }
    fn read_only_controls(&self) {
        // Bound this turn even if callers continuously replace completed reads.
        for _ in 0..8 {
            let Ok(control) = self.receiver.try_recv() else {
                break;
            };
            control.response.send(match control.request {
                Request::Read => Ok(Reply::Settings(self.policy.settings)),
                _ => Err(Error::Unavailable),
            });
        }
    }
    fn chain_events(&mut self) -> Result<(), Error> {
        let Some(events) = &mut self.events else {
            return Ok(());
        };
        let batch = events
            .reader
            .after(&events.cursor, 64)
            .map_err(|error| match error {
                events::Error::Gap { missed, .. } => Error::FeedGap {
                    source: "chain",
                    missed,
                },
                _ => Error::Data("chain event feed"),
            })?;
        for event in &batch.records {
            for effect in event.effects() {
                if let Effect::TopChanged(block) = effect {
                    self.policy.top(block.kind, self.clock.now())?;
                    if let Some(log) = &self.logging {
                        let _ = event_log::top(log, &self.database, block);
                    }
                    self.state.update(|s| s.top_events += 1);
                }
            }
        }
        let revision = batch.cursor.revision();
        events.cursor = batch.cursor;
        self.state.update(|s| s.revision = Some(revision));
        Ok(())
    }
    fn pool_events(&mut self) -> Result<(), Error> {
        let binding = self
            .parent
            .worker_bindings()
            .ok_or(Error::Unavailable)?
            .admission;
        let pool = self.pool.as_mut().expect("initialized");
        let Some(batch) = pool.next(&binding, &self.database)? else {
            // Temporary retirement is not a new initialization. Keep one
            // bounded accumulated batch and wait for the supervisor's binding.
            self.flushing = true;
            return Ok(());
        };
        if let Some(log) = &self.logging {
            // Native logs the consumed hashes even when automatic emission is
            // disabled. Admission is bounded and never waits for output I/O;
            // its disposition cannot replay a feed or change an owned command.
            let _ = event_log::pool(log, batch.events.iter().map(|e| e.transaction.hash()));
        }
        for event in &batch.events {
            self.state.update(|s| s.pool_events += 1);
            if self.policy.settings.auto_emit_microblocks {
                if self.hashes.len() == 1024 {
                    return Err(Error::Capacity);
                }
                self.hashes.push(event.transaction.hash());
            }
        }
        pool.cursor = batch.cursor;
        // Bound each read. Continue coalescing until the currently queued feed
        // is consumed; never turn an oversized batch into successful prefixes.
        self.flushing = batch.closed || pool.cursor != pool.client.event_cursor();
        if !self.flushing && !self.hashes.is_empty() {
            self.pending = Some(Intent {
                command: Command::Until {
                    hashes: std::mem::take(&mut self.hashes)
                        .into_iter()
                        .map(|h| h.0.to_vec())
                        .collect(),
                    maximum: 10,
                },
                purpose: Purpose::Transactions,
                response: None,
            });
        }
        Ok(())
    }
    fn control(&mut self) -> Result<(), Error> {
        let Ok(Control { request, response }) = self.receiver.try_recv() else {
            return Ok(());
        };
        match request {
            Request::Read => response.send(Ok(Reply::Settings(self.policy.settings))),
            Request::Interval(kind, seconds) => {
                response.send(
                    self.policy
                        .interval(kind, seconds, self.clock.now())
                        .map(|()| Reply::Applied),
                );
            }
            Request::Auto(enabled) => {
                if enabled && !self.policy.settings.auto_emit_microblocks {
                    let Some(pool) = self.current_pool() else {
                        response.send(Err(Error::Unavailable));
                        return Ok(());
                    };
                    match pool.peek(100, None, None) {
                        Ok(ticket) => {
                            self.state.update(|s| s.pool_peeks += 1);
                            self.active = Some(Active::Peek { ticket, response });
                        }
                        Err(error) => response.send(Err(Error::Pool(error))),
                    }
                } else {
                    self.policy.auto(enabled);
                    response.send(Ok(Reply::Applied));
                }
            }
            Request::Emit(command) => {
                self.pending = Some(Intent {
                    command,
                    purpose: Purpose::Direct,
                    response: Some(response),
                })
            }
        }
        Ok(())
    }
    fn dispatch(&mut self) -> Result<(), Error> {
        let gate = self.state.gate.clone();
        let _guard = gate.lock().unwrap_or_else(|e| e.into_inner());
        match self.state.active() {
            Ok(()) => (),
            Err(Error::Unavailable) => return Ok(()),
            Err(error) => return Err(error),
        }
        let Some(pow) = self.parent.pow() else {
            return self.unsupported();
        };
        if !pow.status().ready {
            return Ok(());
        }
        if pow.status().active_consensus != Some(ae_protocol::ConsensusAlgorithm::OnDemand) {
            return self.unsupported();
        }
        let Some(generation) = self.parent.commands() else {
            return Ok(());
        };
        let intent = self.pending.take().expect("pending command");
        match generation.client.submit(intent.command) {
            Ok(ticket) => {
                let id = ticket.accepted().id;
                self.state.update(|s| {
                    s.admitted_commands += 1;
                    s.last_command_id = Some(id);
                    match intent.purpose {
                        Purpose::Bootstrap => s.bootstrap_commands += 1,
                        Purpose::Timer => s.timer_commands += 1,
                        Purpose::Transactions => s.transaction_commands += 1,
                        Purpose::Enable => s.enable_commands += 1,
                        Purpose::Direct => (),
                    }
                });
                self.active = Some(Active::Command {
                    ticket,
                    purpose: intent.purpose,
                    response: intent.response,
                });
            }
            Err(rejected) => {
                let rejected = *rejected;
                self.pending = Some(Intent {
                    command: rejected.command,
                    purpose: intent.purpose,
                    response: intent.response,
                });
                if !matches!(
                    rejected.error,
                    service::Error::Busy | service::Error::Closed
                ) {
                    return Err(Error::Command(rejected.error));
                }
            }
        }
        Ok(())
    }
    fn unsupported(&mut self) -> Result<(), Error> {
        // No command was submitted. Report this dispatch failure to the owned
        // control caller before terminal cleanup closes the remaining queue.
        // Already accepted command tickets are never passed through this path.
        if let Some(intent) = self.pending.take()
            && let Some(response) = intent.response
        {
            response.send(Err(Error::UnsupportedConsensus));
        }
        Err(Error::UnsupportedConsensus)
    }
    fn poll_active(&mut self) -> Result<(), Error> {
        // Retain the accepted ticket in the engine until polling returns a
        // terminal disposition. A polling unwind must leave drain its owner.
        match self.active.as_ref() {
            None => return Ok(()),
            Some(Active::Command { ticket, .. }) => {
                let result = ticket.try_result();
                if matches!(result, Ok(None)) {
                    return Ok(());
                }
                let Some(Active::Command {
                    purpose, response, ..
                }) = self.active.take()
                else {
                    unreachable!("polled command remains owned")
                };
                match result {
                    Ok(Some(completion)) => {
                        self.state.update(|s| {
                            s.completed_commands += 1;
                            if !completion
                                .result
                                .as_ref()
                                .is_ok_and(|report| report.command.result.is_ok())
                            {
                                s.unsuccessful_commands += 1;
                            }
                        });
                        if matches!(purpose, Purpose::Bootstrap) {
                            self.bootstrap_completion(&completion)?;
                        }
                        if matches!(purpose, Purpose::Enable) {
                            self.policy.auto(true);
                        }
                        if let Some(response) = response {
                            response.send(Ok(if matches!(purpose, Purpose::Direct) {
                                Reply::Command(completion)
                            } else {
                                Reply::Applied
                            }));
                        }
                    }
                    Err(error) => {
                        if let Some(response) = response {
                            response.send(Err(Error::Command(error.clone())));
                        }
                        return Err(Error::Command(error));
                    }
                    Ok(None) => unreachable!("pending command retains its ticket"),
                }
            }
            Some(Active::Peek { ticket, .. }) => {
                let result = ticket.wait_timeout(Duration::ZERO);
                if matches!(result, Err(worker::Error::Timeout)) {
                    return Ok(());
                }
                let Some(Active::Peek { response, .. }) = self.active.take() else {
                    unreachable!("polled pool read remains owned")
                };
                match result {
                    Err(error) => response.send(Err(Error::Pool(error))),
                    Ok(transactions) => {
                        if self.state.closing.load(Ordering::Acquire) {
                            response.send(Err(Error::Closed));
                        } else if transactions.is_empty() {
                            self.policy.auto(true);
                            response.send(Ok(Reply::Applied));
                        } else {
                            if let Some(log) = &self.logging {
                                let _ = event_log::existing(log, transactions.len());
                            }
                            self.pending = Some(Intent {
                                command: Command::Until {
                                    hashes: transactions
                                        .iter()
                                        .map(|tx| tx.hash().0.to_vec())
                                        .collect(),
                                    maximum: 50,
                                },
                                purpose: Purpose::Enable,
                                response: Some(response),
                            });
                        }
                    }
                }
            }
        }
        Ok(())
    }
    fn bootstrap_completion(&mut self, completion: &service::Completion) -> Result<(), Error> {
        use ae_sync::chain::on_demand::{control, runtime as command};
        if completion
            .result
            .as_ref()
            .is_ok_and(|report| report.command.result.is_ok())
        {
            return Ok(());
        }
        if completion.result.as_ref().is_ok_and(|report| {
            bootstrap::producer_retired(
                &completion.accepted.command,
                report,
                self.state.closing.load(Ordering::Acquire),
            )
        }) {
            return Ok(());
        }
        let admission_error = completion.result.as_ref().ok().and_then(|report| {
            if matches!(&completion.accepted.command, Command::Key)
                && report.command.produced.is_empty()
                && report.admissions.is_empty()
                && report.promotions.is_empty()
                && report.cancelled_packing.is_none()
                && !report.recovery_required
                && let Err(control::Error::Host(command::Error::AdmissionStart(error))) =
                    &report.command.result
            {
                Some(error)
            } else {
                None
            }
        });
        // Shutdown closes the emitter before importer intake. A key already
        // being prepared can reach admission in between intake close and
        // producer stop. Keep its unsuccessful receipt, with no new intent.
        if matches!(admission_error, Some(ae_sync::chain::Error::Closed))
            && self.state.closing.load(Ordering::Acquire)
        {
            return Ok(());
        }
        if matches!(admission_error, Some(ae_sync::chain::Error::Busy)) {
            // This accepted command is already terminal, with no accepted
            // import or other observed side effect. Keep one bounded intent;
            // ordinary dispatch still fences activation and requested close.
            // This local quota retry is a Rust operational extension. Native
            // initialization fails visibly if its synchronous emit_kb fails.
            self.pending = Some(Intent {
                command: Command::Key,
                purpose: Purpose::Bootstrap,
                response: None,
            });
            return Ok(());
        }
        let cancelled = matches!(&completion.result, Err(service::Error::Cancelled))
            || completion.result.as_ref().is_ok_and(|report| {
                matches!(
                    &report.command.result,
                    Err(control::Error::Host(command::Error::Stopped))
                )
            });
        if cancelled
            && (self.state.closing.load(Ordering::Acquire) || !self.parent.runtime_running())
        {
            return Ok(());
        }
        // Never silently complete bootstrap after an actual failed command.
        // The original completion remains in the command owner's receipt path,
        // including any committed prefix; no partial work is reconstructed.
        Err(Error::BootstrapFailed {
            command_id: completion.accepted.id,
        })
    }
    fn drain(&mut self) {
        if let Some(intent) = self.pending.take()
            && let Some(response) = intent.response
        {
            response.send(Err(Error::Closed));
        }
        while let Ok(control) = self.receiver.try_recv() {
            control.response.send(Err(Error::Closed));
        }
        while self.active.is_some() {
            if let Err(error) = self.poll_active() {
                self.state.update(|s| {
                    s.failure.get_or_insert(error);
                });
            }
            self.publish();
            if self.active.is_some() {
                thread::sleep(Duration::from_millis(2));
            }
        }
        if let Some(intent) = self.pending.take()
            && let Some(response) = intent.response
        {
            response.send(Err(Error::Closed));
        }
    }
}
