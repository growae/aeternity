// aec_sync:ask_all_for_node_info/collect_infos/process_infos, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: LICENSE.
use super::*;
use ae_types::Unsigned;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
    time::Instant,
};

pub const DEFAULT_TIMEOUT: Duration = Duration::from_millis(8500);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peers {
    pub verified: Unsigned,
    pub unverified: Unsigned,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    RequestTimeout,
    Timeout,
    NoConnection,
    RequestAlreadyInProgress,
    Disconnected,
    Refused(Vec<u8>),
    MalformedResponse,
    Runtime(net::Error),
}
// None is the native 'none' empty-map projection. Peer counts follow snapshot
// order: pmap_gather and process_infos each reverse the successful rows.
#[derive(Debug, Default)]
pub struct Report {
    pub versions: Option<BTreeMap<Vec<u8>, usize>>,
    pub revisions: Option<BTreeMap<Vec<u8>, usize>>,
    pub vendors: Option<BTreeMap<Vec<u8>, usize>>,
    pub os: Option<BTreeMap<Vec<u8>, usize>>,
    pub failed: Option<Vec<(Failure, usize)>>,
    pub peers: Vec<Peers>,
    // Unread replies retain count and payload credits, never the jobs lease.
    memory: Vec<OwnedSemaphorePermit>,
    _slot: Option<OwnedSemaphorePermit>,
}
pub struct Ticket {
    reply: oneshot::Receiver<Result<Report, Error>>,
    deadline: Instant,
}
impl Ticket {
    pub async fn wait(self) -> Result<Report, Error> {
        tokio::time::timeout_at(self.deadline, self.reply)
            .await
            .map_err(|_| Error::Timeout)?
            .unwrap_or(Err(Error::Closed))
    }
}
struct Request {
    timeout: Duration,
    deadline: Instant,
    reply: oneshot::Sender<Result<Report, Error>>,
    slot: OwnedSemaphorePermit,
}
impl Request {
    fn respond(self, result: Result<Report, Error>) {
        // A ticket can first be polled long after the gen_server call budget.
        // Keep timely results, but never enqueue a late report or its credits.
        let reply = if Instant::now() >= self.deadline {
            drop(result);
            drop(self.slot);
            Err(Error::Timeout)
        } else {
            result.map(|mut report| {
                report._slot = Some(self.slot);
                report
            })
        };
        let _ = self.reply.send(reply);
    }
}
#[derive(Clone)]
pub(super) struct Client {
    send: mpsc::Sender<Request>,
    slots: Arc<Semaphore>,
    maximum_timeout: Duration,
}
impl Client {
    fn request(&self, timeout: Duration, deadline: Instant) -> Result<Ticket, Error> {
        if timeout > self.maximum_timeout {
            return Err(Error::Configuration);
        }
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let (reply, received) = oneshot::channel();
        self.send
            .try_send(Request {
                timeout,
                deadline,
                reply,
                slot,
            })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
                mpsc::error::TrySendError::Full(_) => Error::Busy,
            })?;
        Ok(Ticket {
            reply: received,
            deadline,
        })
    }
}
fn deadline(timeout: Duration) -> Result<Instant, Error> {
    if timeout <= Duration::from_secs(3) {
        return Err(Error::Configuration);
    }
    let now = Instant::now();
    let outer = timeout
        .checked_add(Duration::from_secs(2))
        .ok_or(Error::Configuration)?;
    now.checked_add(outer).ok_or(Error::Configuration)?;
    now.checked_add(timeout).ok_or(Error::Configuration)
}
impl Handle {
    pub fn ask_all_for_node_info(&self) -> Result<Ticket, Error> {
        self.ask_all_for_node_info_with_timeout(DEFAULT_TIMEOUT)
    }
    pub fn ask_all_for_node_info_with_timeout(&self, timeout: Duration) -> Result<Ticket, Error> {
        let deadline = deadline(timeout)?;
        // Native opt_call falls back only if sync is absent, not on a running
        // caller's timeout. Accepted jobs remain owned after observation ends.
        if !self.status().running || *self.stop.borrow() {
            let (send, reply) = oneshot::channel();
            let _ = send.send(Ok(Report::default()));
            return Ok(Ticket { reply, deadline });
        }
        self.node_info.request(timeout, deadline)
    }
}

pub(super) struct Owner {
    requests: mpsc::Receiver<Request>,
    open: bool,
    tasks: Tasks<(), ()>,
    stop: watch::Sender<bool>,
    regulator: Regulator,
    peers: crate::pool::Reader,
    transports: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    limits: message::Limits,
    maximum_peers: usize,
}
impl Owner {
    pub(super) fn new(
        regulator: Regulator,
        peers: crate::pool::Reader,
        config: &Config,
    ) -> (Client, Self) {
        let (send, requests) = mpsc::channel(config.concurrent);
        let (stop, _) = watch::channel(false);
        (
            Client {
                send,
                slots: Arc::new(Semaphore::new(config.concurrent)),
                maximum_timeout: config.timeout,
            },
            Self {
                requests,
                open: true,
                tasks: Tasks::new(),
                stop,
                regulator,
                peers,
                transports: Arc::new(Semaphore::new(config.peers)),
                bytes: Arc::new(Semaphore::new(config.read_bytes)),
                limits: config.messages,
                maximum_peers: config.peers,
            },
        )
    }
    pub(super) async fn next(&mut self) {
        tokio::select! {
            request = self.requests.recv(), if self.open => match request {
                Some(request) => {
                    self.tasks.insert((), batch(request, self.regulator.clone(), self.peers.clone(), self.stop.subscribe(), self.transports.clone(), self.bytes.clone(), self.limits, self.maximum_peers));
                },
                None => self.open = false,
            },
            _ = self.tasks.next() => (),
        }
    }
    pub(super) async fn finish(&mut self) {
        self.requests.close();
        self.stop.send_replace(true);
        while let Ok(request) = self.requests.try_recv() {
            request.respond(Err(Error::Closed));
        }
        while self.tasks.len() != 0 {
            self.tasks.next().await;
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}
async fn cancelled(stop: &mut watch::Receiver<bool>) {
    while !*stop.borrow_and_update() {
        if stop.changed().await.is_err() {
            break;
        }
    }
}
#[allow(clippy::too_many_arguments)]
async fn batch(
    request: Request,
    regulator: Regulator,
    peers: crate::pool::Reader,
    mut stop: watch::Receiver<bool>,
    transports: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    limits: message::Limits,
    maximum_peers: usize,
) {
    let lease = tokio::select! {
        biased;
        _ = cancelled(&mut stop) => Err(Error::Closed),
        lease = regulator.raw() => lease,
    };
    let lease = match lease {
        Ok(lease) => lease,
        Err(error) => {
            request.respond(Err(error));
            return;
        }
    };
    // Snapshot AFTER raw admission, matching the original callback boundary.
    let snapshot = tokio::select! {
        biased;
        _ = cancelled(&mut stop) => Err(Error::Closed),
        result = tokio::time::timeout(request.timeout + Duration::from_secs(2), async {
            peers.peers().map_err(pool_error)?.wait().await.map_err(pool_error)
        }) => result.unwrap_or(Err(Error::Timeout)),
    };
    let result = match snapshot {
        Ok(peers) if peers.len() <= maximum_peers => {
            collect(peers, request.timeout, stop, transports, bytes, limits).await
        }
        Ok(_) => Err(Error::ResourceLimit),
        Err(error) => Err(error),
    };
    request.respond(result);
    // Reply production, not receiver polling, ends the raw jobs callback.
    drop(lease);
}
fn pool_error(error: crate::pool::Error) -> Error {
    match error {
        crate::pool::Error::Busy => Error::Busy,
        _ => Error::Closed,
    }
}
async fn collect(
    peers: Vec<net::Client>,
    timeout: Duration,
    mut stop: watch::Receiver<bool>,
    transports: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    limits: message::Limits,
) -> Result<Report, Error> {
    let mut tasks = Tasks::new();
    let (cancel, cancelled) = watch::channel(false);
    for (index, peer) in peers.into_iter().enumerate() {
        tasks.insert(
            index,
            query(peer, timeout, cancelled.clone(), transports.clone(), limits),
        );
    }
    let mut report = Report::default();
    let mut counts = BTreeMap::new();
    let mut failure = None;
    let mut expired = false;
    let deadline = Instant::now() + timeout + Duration::from_secs(2);
    while tasks.len() != 0 {
        tokio::select! {
            biased;
            _ = self::cancelled(&mut stop), if failure.is_none() => {
                failure = Some(Error::Closed); cancel.send_replace(true);
            },
            _ = tokio::time::sleep_until(deadline), if !expired && failure.is_none() => {
                // Native pmap excludes workers that miss its outer deadline.
                expired = true; cancel.send_replace(true);
            },
            (index, result) = tasks.next() => {
                if failure.is_none() && !expired
                    && let Err(error) = append(&mut report, &mut counts, index, result, &bytes) {
                    failure = Some(error); cancel.send_replace(true);
                }
            },
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    report.peers = counts.into_values().collect();
    Ok(report)
}
async fn query(
    peer: net::Client,
    timeout: Duration,
    mut stop: watch::Receiver<bool>,
    transports: Arc<Semaphore>,
    limits: message::Limits,
) -> Result<net::Received, Failure> {
    let _slot = tokio::select! {
        biased;
        _ = cancelled(&mut stop) => return Err(Failure::Runtime(net::Error::Cancelled)),
        slot = transports.acquire_owned() => slot.map_err(|_| Failure::Runtime(net::Error::Closed))?,
    };
    if peer.is_closed() {
        return Err(Failure::NoConnection);
    }
    let driver = peer.message_limits();
    if driver.body_bytes > limits.body_bytes
        || driver.work_bytes > limits.work_bytes
        || driver.items > limits.items
        || driver.depth > limits.depth
    {
        return Err(Failure::Runtime(net::Error::Configuration));
    }
    let message = Message::new(Kind::GetNodeInfo, 1, BTreeMap::new(), limits)
        .map_err(|e| Failure::Runtime(net::Error::Message(e)))?;
    let ticket = peer
        .request(&message, Some(timeout - Duration::from_secs(3)))
        .map_err(runtime_failure)?;
    // Native wire timeout is T-3000ms; its call wrapper allows another 2000ms.
    // On cancellation, dropping the unidentified request retires this exact
    // connection. Wait for that driver's terminal ownership before finishing.
    let result = tokio::select! {
        biased;
        _ = cancelled(&mut stop) => Err(Failure::Runtime(net::Error::Cancelled)),
        result = tokio::time::timeout(timeout - Duration::from_secs(1), ticket) => match result {
            Ok(Ok(net::Reply::Response(received))) if received.generation == *peer.generation() => Ok(received),
            Ok(Ok(_)) => Err(Failure::MalformedResponse),
            Ok(Err(error)) => Err(runtime_failure(error)),
            Err(_) => Err(Failure::Timeout),
        },
    };
    if matches!(
        &result,
        Err(Failure::RequestTimeout | Failure::Timeout | Failure::Runtime(net::Error::Cancelled))
    ) {
        peer.shutdown();
    }
    if peer.is_closed() {
        peer.monitor().wait().await;
    }
    result
}
fn runtime_failure(error: net::Error) -> Failure {
    use ae_p2p::requests;
    match error {
        net::Error::RequestFailed(requests::Failure::Timeout) => Failure::RequestTimeout,
        net::Error::Request(requests::Error::AlreadyPending) => Failure::RequestAlreadyInProgress,
        net::Error::Request(requests::Error::Disconnected)
        | net::Error::RequestFailed(requests::Failure::Disconnected) => Failure::Disconnected,
        net::Error::Closed => Failure::NoConnection,
        error => Failure::Runtime(error),
    }
}
fn reserve(report: &mut Report, bytes: &Arc<Semaphore>, count: usize) -> Result<(), Error> {
    let count = u32::try_from(count).map_err(|_| Error::ResourceLimit)?;
    let permit = bytes
        .clone()
        .try_acquire_many_owned(count)
        .map_err(|_| Error::ResourceLimit)?;
    report.memory.push(permit);
    Ok(())
}
fn count(map: &mut Option<BTreeMap<Vec<u8>, usize>>, value: &[u8]) {
    *map.get_or_insert_with(BTreeMap::new)
        .entry(value.to_vec())
        .or_default() += 1;
}
fn append(
    report: &mut Report,
    peers: &mut BTreeMap<usize, Peers>,
    index: usize,
    result: Result<net::Received, Failure>,
    bytes: &Arc<Semaphore>,
) -> Result<(), Error> {
    let received = match result {
        Ok(received) => received,
        Err(error) => {
            failed(report, error);
            return Ok(());
        }
    };
    append_message(report, peers, index, received.message(), bytes)
}
fn append_message(
    report: &mut Report,
    peers: &mut BTreeMap<usize, Peers>,
    index: usize,
    response: &Message,
    bytes: &Arc<Semaphore>,
) -> Result<(), Error> {
    let message = match response.details() {
        Details::Response {
            message: Some(Ok(message)),
            ..
        } if message.kind() == Kind::NodeInfo => message,
        Details::Response {
            kind: Kind::NodeInfo,
            message: None,
        } => {
            if let Some(Value::Binary(reason)) = response.fields().get("reason") {
                reserve(report, bytes, reason.len())?;
                failed(report, Failure::Refused(reason.clone()));
            } else {
                failed(report, Failure::MalformedResponse);
            }
            return Ok(());
        }
        _ => {
            failed(report, Failure::MalformedResponse);
            return Ok(());
        }
    };
    let field = |name: &str| match message.fields().get(name) {
        Some(Value::Binary(value)) => Some(value.as_slice()),
        _ => None,
    };
    let integer = |name: &str| match message.fields().get(name) {
        Some(Value::Integer(value)) => Some(value),
        _ => None,
    };
    let Some((version, revision, vendor, os, verified, unverified)) = (|| {
        Some((
            field("version")?,
            field("revision")?,
            field("vendor")?,
            field("os")?,
            integer("verified_peers")?,
            integer("unverified_peers")?,
        ))
    })() else {
        failed(report, Failure::MalformedResponse);
        return Ok(());
    };
    let count = [
        version.len(),
        revision.len(),
        vendor.len(),
        os.len(),
        verified.as_bytes().len(),
        unverified.as_bytes().len(),
    ]
    .into_iter()
    .try_fold(0usize, |n, m| n.checked_add(m))
    .ok_or(Error::ResourceLimit)?;
    reserve(report, bytes, count)?;
    self::count(&mut report.versions, version);
    self::count(&mut report.revisions, revision);
    self::count(&mut report.vendors, vendor);
    self::count(&mut report.os, os);
    peers.insert(
        index,
        Peers {
            verified: verified.clone(),
            unverified: unverified.clone(),
        },
    );
    Ok(())
}
fn failed(report: &mut Report, error: Failure) {
    let failures = report.failed.get_or_insert_with(Vec::new);
    if let Some((_, count)) = failures.iter_mut().find(|(known, _)| *known == error) {
        *count += 1;
    } else {
        failures.push((error, 1));
    }
}

#[cfg(test)]
mod tests;
