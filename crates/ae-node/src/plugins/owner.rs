use super::{
    Error, Plan,
    host::Host,
    protocol::{self, HostFrame, PluginFrame},
};
use crate::{
    configuration::updates::{
        self,
        publication::{Permit, State as Publication},
    },
    operational_log, runtime,
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    thread::JoinHandle,
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Prepared,
    Starting,
    Active,
    Data,
    Stopping,
    Joined,
    Failed,
}
#[derive(Clone, Debug)]
pub struct PackageStatus {
    pub name: String,
    pub version: String,
    pub phase: Phase,
    pub process_id: Option<u32>,
    pub accepted: u64,
    pub completed: u64,
    pub in_flight: Option<u64>,
    pub joined: bool,
    pub failure: Option<Error>,
}
#[derive(Clone, Debug)]
pub struct Status {
    pub closing: bool,
    pub joined: bool,
    pub failure: Option<Error>,
    pub packages: Vec<PackageStatus>,
}
struct State {
    closing: bool,
    joined: bool,
    failure: Option<Error>,
    next: u64,
    packages: BTreeMap<String, PackageStatus>,
}
struct Shared {
    state: Mutex<State>,
    closing: watch::Sender<bool>,
    permit: Permit,
    parent: runtime::Handle,
}
impl Shared {
    fn close(&self) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).closing = true;
        self.closing.send_replace(true);
    }
    fn usable(&self) -> bool {
        !*self.closing.borrow()
            && self.permit.state() == Publication::Active
            && self.parent.status().ready
    }
    fn update(&self, name: &str, update: impl FnOnce(&mut PackageStatus)) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(status) = state.packages.get_mut(name) {
            update(status);
            // Admin status must expose failures while the owner continues
            // serving independent plugins, including after a worker exits.
            if let Some(error) = status.failure.clone() {
                state.failure.get_or_insert(error);
            }
        }
    }
}
struct Credit {
    _count: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
}
struct Call {
    id: u64,
    bytes: Vec<u8>,
    reply: oneshot::Sender<Reply>,
    credit: Arc<Credit>,
}
#[derive(Clone)]
struct Entry {
    sender: mpsc::Sender<Call>,
    count: Arc<Semaphore>,
}
pub struct Reply {
    pub id: u64,
    pub result: Result<Value, Error>,
    _credit: Arc<Credit>,
}
pub struct Ticket {
    id: u64,
    receiver: oneshot::Receiver<Reply>,
    _credit: Arc<Credit>,
}
impl Ticket {
    pub fn id(&self) -> u64 {
        self.id
    }
    pub async fn wait(self) -> Result<Reply, Error> {
        self.receiver.await.map_err(|_| Error::UnknownOutcome)
    }
}
#[derive(Clone)]
pub struct Handle {
    shared: Arc<Shared>,
    entries: Arc<BTreeMap<String, Entry>>,
    bytes: Arc<Semaphore>,
    frame: usize,
}
impl Handle {
    pub fn status(&self) -> Status {
        let state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        Status {
            closing: state.closing,
            joined: state.joined,
            failure: state.failure.clone(),
            packages: state.packages.values().cloned().collect(),
        }
    }
    /// Busy is returned before acceptance. Dropping a Ticket never replays a call.
    pub fn call(&self, name: &str, method: &str, arguments: Value) -> Result<Ticket, Error> {
        if method.is_empty() || method.len() > 128 {
            return Err(Error::Protocol);
        }
        super::configuration::bounded(&arguments, self.frame)?;
        let entry = self
            .entries
            .get(name)
            .ok_or_else(|| Error::Missing(name.into()))?;
        let mut state = self.shared.state.lock().map_err(|_| Error::Closed)?;
        if state.closing {
            return Err(Error::Closed);
        }
        if !self.shared.usable()
            || state
                .packages
                .get(name)
                .is_none_or(|s| s.phase != Phase::Active)
        {
            return Err(Error::Unavailable);
        }
        let id = state
            .next
            .checked_add(1)
            .ok_or(Error::Limit("request IDs"))?;
        let bytes = protocol::encode(
            &HostFrame::Call {
                id,
                method: method.into(),
                arguments,
            }
            .value(),
            self.frame,
        )?;
        let reserve = bytes
            .len()
            .checked_add(self.frame)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or(Error::Limit("frame credits"))?;
        let credit = Arc::new(Credit {
            _count: entry
                .count
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Busy)?,
            _bytes: self
                .bytes
                .clone()
                .try_acquire_many_owned(reserve)
                .map_err(|_| Error::Busy)?,
        });
        let (reply, receiver) = oneshot::channel();
        entry
            .sender
            .try_send(Call {
                id,
                bytes,
                reply,
                credit: credit.clone(),
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::Busy,
                mpsc::error::TrySendError::Closed(_) => Error::Unavailable,
            })?;
        state.next = id;
        state
            .packages
            .get_mut(name)
            .expect("entry has status")
            .accepted += 1;
        Ok(Ticket {
            id,
            receiver,
            _credit: credit,
        })
    }
}
pub struct Owner {
    handle: Handle,
    worker: Option<JoinHandle<Result<(), Error>>>,
}
impl Owner {
    pub(crate) fn prepare(
        plan: Plan,
        cache: updates::Client,
        permit: Permit,
        parent: runtime::Handle,
        logging: Option<operational_log::Handle>,
    ) -> Result<Self, Error> {
        plan.limits.validate()?;
        let (closing, _) = watch::channel(false);
        let statuses = plan
            .packages
            .iter()
            .map(|p| {
                (
                    p.name.clone(),
                    PackageStatus {
                        name: p.name.clone(),
                        version: p.version.to_string(),
                        phase: Phase::Prepared,
                        process_id: None,
                        accepted: 0,
                        completed: 0,
                        in_flight: None,
                        joined: false,
                        failure: None,
                    },
                )
            })
            .collect();
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                closing: false,
                joined: false,
                failure: None,
                next: 0,
                packages: statuses,
            }),
            closing,
            permit,
            parent,
        });
        let mut entries = BTreeMap::new();
        let mut receivers = BTreeMap::new();
        for package in &plan.packages {
            if package.executable.is_some() {
                let (sender, receiver) = mpsc::channel(plan.limits.queued_calls);
                entries.insert(
                    package.name.clone(),
                    Entry {
                        sender,
                        count: Arc::new(Semaphore::new(plan.limits.queued_calls + 1)),
                    },
                );
                receivers.insert(package.name.clone(), receiver);
            }
        }
        // Retained calls/replies receive half of the byte budget. Input and
        // output receive separate quarters, so a complete input waiting for a
        // host reply cannot consume the credit needed to write that reply.
        // These account for bounded frames, not arbitrary child process RSS.
        let quarter = plan.limits.total_frame_bytes / 4;
        let incoming_bytes = Arc::new(Semaphore::new(quarter));
        let outgoing_bytes = Arc::new(Semaphore::new(quarter));
        let handle = Handle {
            shared: shared.clone(),
            entries: Arc::new(entries),
            bytes: Arc::new(Semaphore::new(plan.limits.total_frame_bytes - quarter * 2)),
            frame: plan.limits.frame_bytes,
        };
        let worker = std::thread::Builder::new()
            .name("plugin-owner".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(Error::from)?;
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    runtime.block_on(supervise(
                        plan,
                        cache,
                        logging,
                        shared.clone(),
                        receivers,
                        incoming_bytes,
                        outgoing_bytes,
                    ))
                }));
                // Runtime drop terminates all owned local I/O tasks. A panic is
                // terminal and never repeats an accepted plugin operation.
                drop(runtime);
                shared.close();
                result.unwrap_or(Err(Error::Join))
            })?;
        Ok(Self {
            handle,
            worker: Some(worker),
        })
    }
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }
    pub fn close(&self) {
        self.handle.shared.close();
    }
    pub async fn shutdown(mut self) -> Result<(), Error> {
        self.close();
        let receiver = self.reap();
        receiver.await.map_err(|_| Error::Join)?
    }
    fn reap(&mut self) -> oneshot::Receiver<Result<(), Error>> {
        let (sender, receiver) = oneshot::channel();
        let Some(worker) = self.worker.take() else {
            let _ = sender.send(Ok(()));
            return receiver;
        };
        // Put the owned join in a shared cell so a reaper spawn failure can
        // synchronously join it instead of detaching the application child.
        let owned = Arc::new(Mutex::new(Some((worker, sender))));
        let work = owned.clone();
        let shared = self.handle.shared.clone();
        let joining = shared.clone();
        if std::thread::Builder::new()
            .name("plugin-join".into())
            .spawn(move || join(work, joining))
            .is_err()
        {
            join(owned, shared);
        }
        receiver
    }
}
type Join = (
    JoinHandle<Result<(), Error>>,
    oneshot::Sender<Result<(), Error>>,
);
fn join(owned: Arc<Mutex<Option<Join>>>, shared: Arc<Shared>) {
    if let Some((worker, sender)) = owned.lock().unwrap_or_else(|e| e.into_inner()).take() {
        let result = worker.join().unwrap_or(Err(Error::Join));
        {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.joined = true;
            state.failure = result.as_ref().err().cloned();
        }
        let _ = sender.send(result);
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.close();
        if self.worker.is_some() {
            drop(self.reap());
        }
    }
}

// OTP records only applications started by this ensure_all_started request.
// The plan is topological. Walk it backwards so every path to a shared
// dependency is known before visiting that dependency. An application
// already running when the request entered a branch stays running.
fn rollback_order<'a>(
    plan: &'a Plan,
    failed: &'a str,
    attempted: &BTreeMap<(&str, &str), usize>,
    settled: &BTreeMap<&str, usize>,
) -> Vec<&'a str> {
    let mut entered = BTreeMap::from([(failed, 0)]);
    let mut order = Vec::new();
    for package in plan.packages.iter().rev() {
        let name = package.name.as_str();
        let Some(&since) = entered.get(name) else {
            continue;
        };
        if name != failed && package.executable.is_some() {
            order.push(name);
        }
        for (dependency, _) in package.plugin_dependencies() {
            let dependency = dependency.as_str();
            let Some(&requested) = attempted.get(&(name, dependency)) else {
                continue;
            };
            let start = since.max(requested);
            if settled.get(dependency).is_some_and(|&end| end > start) {
                entered
                    .entry(dependency)
                    .and_modify(|at| *at = (*at).min(start))
                    .or_insert(start);
            }
        }
    }
    order.sort_unstable_by_key(|name| std::cmp::Reverse(settled[*name]));
    order
}

type WorkerResult = Result<Option<mpsc::Receiver<Call>>, Error>;
type RollbackResult<'a> = Vec<(&'a Arc<super::Package>, WorkerResult)>;
type Worker<'a> = (
    &'a Arc<super::Package>,
    watch::Sender<bool>,
    tokio::task::JoinHandle<WorkerResult>,
);

// Keep a whole rollback group unavailable until every previous process
// has stopped in reverse order. In particular, a relay must not be able
// to start a second copy of a prerequisite still draining its last call.
async fn finish_rollback<'a>(
    failed: &'a str,
    workers: Vec<Worker<'a>>,
) -> (&'a str, RollbackResult<'a>) {
    let mut finished = Vec::with_capacity(workers.len());
    for (package, stop, task) in workers {
        stop.send_replace(true);
        finished.push((package, task.await.unwrap_or(Err(Error::Join))));
    }
    (failed, finished)
}

async fn supervise(
    plan: Plan,
    cache: updates::Client,
    logging: Option<operational_log::Handle>,
    shared: Arc<Shared>,
    mut receivers: BTreeMap<String, mpsc::Receiver<Call>>,
    incoming_bytes: Arc<Semaphore>,
    outgoing_bytes: Arc<Semaphore>,
) -> Result<(), Error> {
    let mut closing = shared.closing.subscribe();
    while !shared.usable() {
        if *closing.borrow()
            || shared.permit.state() == Publication::Discarded
            || !shared.parent.status().running
        {
            shared.close();
            for package in &plan.packages {
                shared.update(&package.name, |s| {
                    s.phase = Phase::Joined;
                    s.joined = true;
                });
            }
            return Ok(());
        }
        tokio::select! { _ = closing.changed() => {}, _ = tokio::time::sleep(Duration::from_millis(5)) => {} }
    }
    let mut workers = Vec::new();
    let mut first_error = None;
    // Startup can reveal additional failures after the plan has been
    // assembled. Keep their causes local to this activation attempt.
    let mut unavailable = plan.unavailable_dependencies.clone();
    // aeu_plugins starts each runnable application independently. Park
    // each consumer at its first unresolved dependency, leaving unrelated
    // branches free to start. The catalog's bounded DAG contains each
    // package once, so there is at most one waiter or startup per package.
    let mut pending: VecDeque<_> = plan.packages.iter().collect();
    let mut waiting = BTreeMap::<&str, Vec<_>>::new();
    let mut settled = BTreeMap::new();
    let mut sequence = 0usize;
    let mut rollbacks = FuturesUnordered::new();
    let mut retiring = BTreeSet::new();
    let mut starting = FuturesUnordered::new();
    // Each runnable application makes an independent ensure_all_started
    // request. A consumer reaching an edge for the first time can demand
    // a new start after a refusal, blocked start or clean rollback. Existing
    // waiters share one result. A restarted chain can revisit an edge,
    // so bound total additional starts as well as simultaneous workers.
    let mut attempted = BTreeMap::new();
    let mut restartable = BTreeMap::new();
    let mut remaining_starts = plan.limits.dependency_edges;
    while shared.usable() {
        let (completed, failed) = if let Some(package) = pending.pop_front() {
            let dependency = {
                let state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                // A known missing name after a pending worker cannot mask
                // that worker's own startup result. Check declared order.
                package
                    .plugin_dependencies()
                    .find_map(|(name, _)| match state.packages.get(name) {
                        Some(_) if retiring.contains(name.as_str()) => Some(Err(name.as_str())),
                        Some(status)
                            if !settled.contains_key(name.as_str())
                                && !matches!(status.phase, Phase::Active | Phase::Data) =>
                        {
                            Some(Err(name.as_str()))
                        }
                        Some(_)
                            if package.executable.is_some()
                                && remaining_starts > 0
                                && restartable.contains_key(name.as_str())
                                && !attempted
                                    .contains_key(&(package.name.as_str(), name.as_str())) =>
                        {
                            Some(Err(name.as_str()))
                        }
                        Some(status) => unavailable
                            .get(name)
                            .cloned()
                            .or_else(|| {
                                (!matches!(status.phase, Phase::Active | Phase::Data))
                                    .then(|| name.clone())
                            })
                            .map(|cause| Ok((cause, restartable.contains_key(name.as_str())))),
                        None => (!package.optional_applications.contains(name))
                            .then(|| Ok((name.clone(), false))),
                    })
            };
            let failure = match dependency {
                Some(Err(name)) => {
                    // Waiting for a stop is not itself a start attempt.
                    // Recheck the dependency after the old worker joins.
                    if !retiring.contains(name) {
                        attempted.insert((package.name.as_str(), name), sequence);
                        if let Some(retry) = restartable.remove(name) {
                            remaining_starts -= 1;
                            settled.remove(name);
                            // This is a new ensure request. Discard only this
                            // application's previous traversal and failure.
                            // Its existing waiters still share one attempt.
                            attempted.retain(|(consumer, _), _| *consumer != name);
                            Arc::make_mut(&mut unavailable).remove(name);
                            pending.push_front(retry);
                        }
                    }
                    waiting.entry(name).or_default().push(package);
                    continue;
                }
                Some(Ok((name, retryable))) => {
                    // A blocked consumer never spawned a worker. Its unused
                    // queue can serve a later request through another branch,
                    // even when several consumers lie between it and the
                    // declined leaf. A missing dependency remains terminal.
                    if retryable && package.executable.is_some() {
                        restartable.insert(package.name.as_str(), package);
                    }
                    // A data application can be loaded even when a runnable
                    // consumer must report a failure through it.
                    Arc::make_mut(&mut unavailable).insert(package.name.clone(), name.clone());
                    Some(Error::DependencyFailed(name))
                }
                None => None,
            };
            if package.executable.is_none() {
                match package.verify() {
                    Ok(()) => shared.update(&package.name, |s| s.phase = Phase::Data),
                    Err(error) => {
                        shared.update(&package.name, |s| {
                            s.phase = Phase::Failed;
                            s.failure = Some(error.clone());
                            s.joined = true;
                        });
                        first_error.get_or_insert(error);
                    }
                }
            } else if let Some(error) = failure {
                Host::report(logging.as_ref(), &package.name, Err(&error));
                shared.update(&package.name, |s| {
                    s.phase = Phase::Failed;
                    s.failure = Some(error.clone());
                    s.joined = true;
                });
                first_error.get_or_insert(error);
            } else {
                let host = Host::new(
                    package.clone(),
                    plan.clone(),
                    cache.clone(),
                    shared.parent.clone(),
                    logging.clone(),
                );
                let (ready, started) = oneshot::channel();
                let (stop, stopped) = watch::channel(false);
                let task = tokio::spawn(process(
                    host,
                    shared.clone(),
                    receivers.remove(&package.name).expect("runnable receiver"),
                    stopped,
                    ready,
                    incoming_bytes.clone(),
                    outgoing_bytes.clone(),
                ));
                // Consumers are spawned only after their dependencies are
                // ready, so reverse spawn order remains a valid stop order.
                workers.push((package, stop, task));
                starting.push(async move { (package, started.await.unwrap_or(Err(Error::Join))) });
                continue;
            }
            (package.name.as_str(), package.executable.is_some())
        } else {
            let (package, started) = tokio::select! {
                Some(outcome) = starting.next() => outcome,
                Some((failed, group)) = rollbacks.next() => {
                    let group: RollbackResult<'_> = group;
                    for (stopped, result) in group {
                        let name = stopped.name.as_str();
                        retiring.remove(name);
                        match result {
                            Ok(Some(calls)) => {
                                receivers.insert(stopped.name.clone(), calls);
                                restartable.insert(name, stopped);
                            }
                            Ok(None) => {}
                            Err(error) => { first_error.get_or_insert(error); }
                        }
                        if let Some(dependents) = waiting.remove(name) {
                            pending.extend(dependents);
                        }
                    }
                    retiring.remove(failed);
                    if let Some(dependents) = waiting.remove(failed) {
                        pending.extend(dependents);
                    }
                    continue;
                }
                else => {
                    debug_assert!(waiting.is_empty() && retiring.is_empty());
                    break;
                }
            };
            let name = package.name.as_str();
            let failed = started.is_err();
            if let Err(error) = started {
                if error == Error::StartFailed {
                    // Join the declined process before releasing its waiters.
                    // Only a clean pre-Ready refusal returns an unused queue.
                    let index = workers
                        .iter()
                        .position(|(p, _, _)| p.name == name)
                        .expect("starting worker");
                    let (_, _, worker) = workers.remove(index);
                    if let Ok(Ok(Some(calls))) = worker.await {
                        receivers.insert(package.name.clone(), calls);
                        restartable.insert(name, package);
                    }
                }
                first_error.get_or_insert(error);
            }
            (name, failed)
        };
        sequence += 1;
        settled.insert(completed, sequence);
        if failed {
            let mut rollback = Vec::new();
            for name in rollback_order(&plan, completed, &attempted, &settled) {
                let Some(index) = workers.iter().position(|(p, _, _)| p.name == name) else {
                    continue;
                };
                // Admission and call acceptance use the same lock. Preserve
                // accepted tickets, but never issue another call or Stop.
                let mut active = false;
                shared.update(name, |s| {
                    if s.phase == Phase::Active {
                        s.phase = Phase::Stopping;
                        active = true;
                    }
                });
                if active {
                    retiring.insert(name);
                    rollback.push(workers.remove(index));
                }
            }
            if !rollback.is_empty() {
                // Finish an inner rollback before its callers unwind their
                // own prerequisites or request another traversal. Independent
                // groups and unrelated workers remain schedulable.
                retiring.insert(completed);
                rollbacks.push(finish_rollback(completed, rollback));
                continue;
            }
        }
        if let Some(dependents) = waiting.remove(completed) {
            pending.extend(dependents);
        }
    }
    loop {
        if *closing.borrow()
            || shared.permit.state() == Publication::Discarded
            || !shared.parent.status().running
        {
            break;
        }
        tokio::select! { _ = closing.changed() => {}, _ = tokio::time::sleep(Duration::from_millis(5)) => {} }
    }
    shared.close();
    while let Some((_, group)) = rollbacks.next().await {
        for (_, result) in group {
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
    }
    // Close all admission first, then settle and join in reverse dependency
    // order. An accepted active call retains its original deadline and ticket.
    for (_, stop, task) in workers.into_iter().rev() {
        stop.send_replace(true);
        if let Err(error) = task.await.unwrap_or(Err(Error::Join)) {
            first_error.get_or_insert(error);
        }
    }
    for package in &plan.packages {
        shared.update(&package.name, |s| {
            if matches!(s.phase, Phase::Data | Phase::Prepared) {
                s.phase = Phase::Joined;
                s.joined = true;
            }
        });
    }
    // Join order is the reverse of startup order. Keep the first error
    // already visible in live status as the cause of a failed shutdown.
    let state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
    state.failure.clone().or(first_error).map_or(Ok(()), Err)
}

struct Incoming {
    frame: PluginFrame,
    _bytes: OwnedSemaphorePermit,
}
struct Session {
    child: ae_sync::child_process::Child,
    writer: transport::Writer,
    incoming: mpsc::Receiver<Result<Incoming, Error>>,
    reader: tokio::task::JoinHandle<()>,
    io_bytes: Arc<Semaphore>,
    limit: usize,
}
impl Session {
    async fn send(&mut self, frame: &HostFrame) -> Result<(), Error> {
        let reserve = u32::try_from(self.limit + 4).map_err(|_| Error::Limit("frame"))?;
        let _lease = self
            .io_bytes
            .clone()
            .acquire_many_owned(reserve)
            .await
            .map_err(|_| Error::Closed)?;
        let bytes = protocol::encode(&frame.value(), self.limit)?;
        write(&mut self.writer, &bytes).await
    }
    async fn receive(&mut self) -> Result<Incoming, Error> {
        self.incoming.recv().await.ok_or(Error::Protocol)?
    }
    async fn finish(mut self) -> Result<(), Error> {
        self.reader.abort();
        let _ = self.reader.await;
        self.child.finish().map_err(Error::Child)?;
        Ok(())
    }
}
async fn process(
    mut host: Host,
    shared: Arc<Shared>,
    mut calls: mpsc::Receiver<Call>,
    mut stop: watch::Receiver<bool>,
    ready: oneshot::Sender<Result<(), Error>>,
    incoming_bytes: Arc<Semaphore>,
    outgoing_bytes: Arc<Semaphore>,
) -> WorkerResult {
    let name = host.package.name.clone();
    shared.update(&name, |s| {
        s.phase = Phase::Starting;
        s.joined = false;
        s.failure = None;
        s.process_id = None;
    });
    let result = open(&mut host, &shared, incoming_bytes, outgoing_bytes).await;
    let mut session = match result {
        Ok(session) => session,
        Err(error) => {
            shared.update(&name, |s| {
                s.phase = Phase::Failed;
                s.failure = Some(error.clone());
                s.joined = true;
            });
            Host::report(host.logging.as_ref(), &name, Err(&error));
            let _ = ready.send(Err(error.clone()));
            return Err(error);
        }
    };
    let started = tokio::time::timeout(host.plan.limits.startup, async {
        session.send(&host.start()?).await?;
        loop {
            let message = session.receive().await?;
            match message.frame {
                PluginFrame::Ready => return Ok(()),
                PluginFrame::StartFailed => return Err(Error::StartFailed),
                PluginFrame::HostRequest {
                    id,
                    operation,
                    arguments,
                } => {
                    let result = host
                        .request(&operation, &arguments, || shared.usable())
                        .map_err(|e| e.to_string());
                    drop(message._bytes);
                    session.send(&HostFrame::HostReply { id, result }).await?;
                }
                _ => return Err(Error::Protocol),
            }
        }
    })
    .await
    .unwrap_or(Err(Error::Timeout));
    let declined = matches!(started, Err(Error::StartFailed));
    let mut result = started.clone();
    match &started {
        Ok(()) => {
            Host::report(host.logging.as_ref(), &name, Ok(()));
            shared.update(&name, |s| s.phase = Phase::Active);
        }
        Err(error) => {
            // Announce the original startup error before any blocked
            // consumer can report a secondary dependency failure.
            shared.update(&name, |s| s.failure = Some(error.clone()));
        }
    }
    let _ = ready.send(started);
    // Rollback has closed this package to new calls but the application
    // is still live. Drain its bounded accepted queue before sending Stop.
    while result.is_ok() && (!*stop.borrow() || (shared.usable() && !calls.is_empty())) {
        tokio::select! {
            _ = stop.changed() => {},
            message = session.incoming.recv() => {
                result = idle(message, &mut session, &mut host, &shared).await;
            },
            call = calls.recv() => {
                let Some(call) = call else { break; };
                if !shared.usable() { complete(call, Err(Error::NotStarted), &shared, &name); continue; }
                shared.update(&name, |s| s.in_flight = Some(call.id));
                let outcome = tokio::time::timeout(host.plan.limits.call, execute(&call, &mut session, &mut host, &shared)).await.unwrap_or(Err(Error::Timeout));
                let reply = match outcome {
                    Ok(value) => value,
                    Err(error) => { result = Err(error); Err(Error::UnknownOutcome) },
                };
                complete(call, reply, &shared, &name);
            }
        }
    }
    // A refusal precedes admission. A rollback closes admission under
    // the state lock and drains accepted tickets before reaching here.
    // Preserve the same empty channel only for these two transitions.
    let rolled_back = result.is_ok() && *stop.borrow() && shared.usable() && calls.is_empty();
    if !declined && !rolled_back {
        calls.close();
        while let Some(call) = calls.recv().await {
            complete(call, Err(Error::NotStarted), &shared, &name);
        }
    }
    shared.update(&name, |s| s.phase = Phase::Stopping);
    if result.is_ok() {
        result = tokio::time::timeout(host.plan.limits.stop, async {
            session.send(&HostFrame::Stop).await?;
            loop {
                let message = session.receive().await?;
                match message.frame {
                    PluginFrame::Stopped => {
                        while !session.child.exited().map_err(Error::Child)? {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        return Ok(());
                    }
                    PluginFrame::HostRequest {
                        id,
                        operation,
                        arguments,
                    } => {
                        let outcome = host
                            .request(&operation, &arguments, || false)
                            .map_err(|e| e.to_string());
                        drop(message._bytes);
                        session
                            .send(&HostFrame::HostReply {
                                id,
                                result: outcome,
                            })
                            .await?;
                    }
                    _ => return Err(Error::Protocol),
                }
            }
        })
        .await
        .unwrap_or(Err(Error::Timeout));
    }
    let joined = session.finish().await;
    if result.is_ok() {
        result = joined.clone();
    }
    shared.update(&name, |s| {
        s.phase = if result.is_ok() {
            Phase::Joined
        } else {
            Phase::Failed
        };
        s.joined = joined.is_ok();
        s.failure = result.as_ref().err().cloned();
    });
    if let Err(error) = &result {
        Host::report(host.logging.as_ref(), &name, Err(error));
    }
    if (declined || (rolled_back && result.is_ok())) && joined.is_ok() {
        return Ok(Some(calls));
    }
    result.map(|()| None)
}
fn complete(call: Call, result: Result<Value, Error>, shared: &Shared, name: &str) {
    shared.update(name, |s| {
        s.completed += 1;
        s.in_flight = None;
    });
    let _ = call.reply.send(Reply {
        id: call.id,
        result,
        _credit: call.credit,
    });
}
async fn execute(
    call: &Call,
    session: &mut Session,
    host: &mut Host,
    shared: &Shared,
) -> Result<Result<Value, Error>, Error> {
    write(&mut session.writer, &call.bytes).await?;
    loop {
        let message = session.receive().await?;
        match message.frame {
            PluginFrame::Reply { id, result } if id == call.id => {
                return Ok(result.map_err(Error::Rejected));
            }
            PluginFrame::HostRequest {
                id,
                operation,
                arguments,
            } => {
                let result = host
                    .request(&operation, &arguments, || shared.usable())
                    .map_err(|e| e.to_string());
                drop(message._bytes);
                session.send(&HostFrame::HostReply { id, result }).await?;
            }
            _ => return Err(Error::Protocol),
        }
    }
}
async fn idle(
    message: Option<Result<Incoming, Error>>,
    session: &mut Session,
    host: &mut Host,
    shared: &Shared,
) -> Result<(), Error> {
    let message = message.ok_or(Error::Protocol)??;
    if let PluginFrame::HostRequest {
        id,
        operation,
        arguments,
    } = message.frame
    {
        let result = host
            .request(&operation, &arguments, || shared.usable())
            .map_err(|e| e.to_string());
        drop(message._bytes);
        tokio::time::timeout(
            host.plan.limits.call,
            session.send(&HostFrame::HostReply { id, result }),
        )
        .await
        .unwrap_or(Err(Error::Timeout))
    } else {
        Err(Error::Protocol)
    }
}
async fn open(
    host: &mut Host,
    shared: &Shared,
    incoming_bytes: Arc<Semaphore>,
    outgoing_bytes: Arc<Semaphore>,
) -> Result<Session, Error> {
    host.package.verify()?;
    if !shared.usable() {
        return Err(Error::NotStarted);
    }
    let (reader, writer, input, output) = transport::pipes()?;
    let mut command = Command::new(host.package.executable.as_ref().ok_or(Error::NotStarted)?);
    command
        .env_clear()
        .envs(host.plan.environment.iter())
        .current_dir(&host.package.directory)
        .stdin(input)
        .stdout(output)
        .stderr(Stdio::null());
    let child = ae_sync::child_process::Child::spawn(command)?;
    shared.update(&host.package.name, |s| s.process_id = Some(child.id()));
    let (sender, incoming) = mpsc::channel(1);
    let limit = host.plan.limits.frame_bytes;
    let timeout = host.plan.limits.call;
    let bytes = incoming_bytes;
    let reader = tokio::spawn(async move {
        read(reader, sender, bytes, limit, timeout).await;
    });
    Ok(Session {
        child,
        writer,
        incoming,
        reader,
        io_bytes: outgoing_bytes,
        limit,
    })
}
async fn write(writer: &mut transport::Writer, mut bytes: &[u8]) -> Result<(), Error> {
    while !bytes.is_empty() {
        let n = writer.write(bytes).await?;
        if n == 0 {
            return Err(Error::Io(std::io::ErrorKind::WriteZero));
        }
        bytes = &bytes[n..];
    }
    Ok(())
}
async fn exact(reader: &mut transport::Reader, mut bytes: &mut [u8]) -> Result<(), Error> {
    while !bytes.is_empty() {
        let n = reader.read(bytes).await?;
        if n == 0 {
            return Err(Error::Io(std::io::ErrorKind::UnexpectedEof));
        }
        bytes = &mut bytes[n..];
    }
    Ok(())
}
async fn read(
    mut reader: transport::Reader,
    sender: mpsc::Sender<Result<Incoming, Error>>,
    bytes: Arc<Semaphore>,
    limit: usize,
    timeout: Duration,
) {
    loop {
        // The idle prefix wait has no timeout; once a frame begins it owns a
        // bounded completion deadline. It is never cancelled and restarted at
        // a different framing offset when a call arrives.
        let mut length = [0; 4];
        let result = async {
            exact(&mut reader, &mut length[..1]).await?;
            tokio::time::timeout(timeout, async {
                exact(&mut reader, &mut length[1..]).await?;
                let n = u32::from_be_bytes(length);
                if n == 0 || n as usize > limit {
                    return Err(Error::Limit("frame"));
                }
                let lease = bytes
                    .clone()
                    .acquire_many_owned(n)
                    .await
                    .map_err(|_| Error::Closed)?;
                let mut data = vec![0; n as usize];
                exact(&mut reader, &mut data).await?;
                let value = serde_json::from_slice(&data).map_err(|_| Error::Protocol)?;
                let frame = PluginFrame::parse(value)?;
                Ok(Incoming {
                    frame,
                    _bytes: lease,
                })
            })
            .await
            .unwrap_or(Err(Error::Timeout))
        }
        .await;
        let failed = result.is_err();
        if sender.send(result).await.is_err() || failed {
            return;
        }
    }
}

#[cfg(unix)]
mod transport {
    use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
    use std::{
        io::{self, PipeReader, PipeWriter, Read, Write},
        process::Stdio,
    };
    use tokio::io::unix::AsyncFd;
    pub(super) struct Reader(AsyncFd<PipeReader>);
    pub(super) struct Writer(AsyncFd<PipeWriter>);
    impl Reader {
        pub(super) async fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            loop {
                let mut ready = self.0.readable().await?;
                match ready.try_io(|p| p.get_ref().read(bytes)) {
                    Ok(Err(e)) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Ok(v) => return v,
                    Err(_) => continue,
                }
            }
        }
    }
    impl Writer {
        pub(super) async fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            loop {
                let mut ready = self.0.writable().await?;
                match ready.try_io(|p| p.get_ref().write(bytes)) {
                    Ok(Err(e)) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Ok(v) => return v,
                    Err(_) => continue,
                }
            }
        }
    }
    pub(super) fn pipes() -> io::Result<(Reader, Writer, Stdio, Stdio)> {
        let (output_read, output_write) = io::pipe()?;
        let (input_read, input_write) = io::pipe()?;
        fcntl_setfl(&output_read, fcntl_getfl(&output_read)? | OFlags::NONBLOCK)?;
        fcntl_setfl(&input_write, fcntl_getfl(&input_write)? | OFlags::NONBLOCK)?;
        Ok((
            Reader(AsyncFd::new(output_read)?),
            Writer(AsyncFd::new(input_write)?),
            input_read.into(),
            output_write.into(),
        ))
    }
}

#[cfg(windows)]
mod transport {
    use std::{fs::OpenOptions, io, process::Stdio};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::windows::named_pipe::{NamedPipeServer, ServerOptions},
    };
    pub(super) struct Reader {
        pipe: NamedPipeServer,
        connected: bool,
    }
    pub(super) struct Writer {
        pipe: NamedPipeServer,
        connected: bool,
    }
    impl Reader {
        pub(super) async fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            if !self.connected {
                self.pipe.connect().await?;
                self.connected = true;
            }
            self.pipe.read(bytes).await
        }
    }
    impl Writer {
        pub(super) async fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if !self.connected {
                self.pipe.connect().await?;
                self.connected = true;
            }
            self.pipe.write(bytes).await
        }
    }
    pub(super) fn pipes() -> io::Result<(Reader, Writer, Stdio, Stdio)> {
        let name = format!(
            r"\\.\pipe\ae-plugin-{}-{:032x}",
            std::process::id(),
            rand::random::<u128>()
        );
        let outname = format!("{name}-out");
        let inname = format!("{name}-in");
        let output = ServerOptions::new()
            .first_pipe_instance(true)
            .access_inbound(true)
            .access_outbound(false)
            .create(&outname)?;
        let input = ServerOptions::new()
            .first_pipe_instance(true)
            .access_inbound(false)
            .access_outbound(true)
            .create(&inname)?;
        let output_write = OpenOptions::new().write(true).open(outname)?;
        let input_read = OpenOptions::new().read(true).open(inname)?;
        Ok((
            Reader {
                pipe: output,
                connected: false,
            },
            Writer {
                pipe: input,
                connected: false,
            },
            input_read.into(),
            output_write.into(),
        ))
    }
}
