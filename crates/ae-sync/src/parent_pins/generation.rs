// aehttpc_aeternity generation helpers, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice in repository LICENSE.
use super::{Chain, Client, Error, Node, Pending, transport};
use num_bigint::BigInt;
use serde_json::Value;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    time::Instant,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    // Native generation reads return the decoded JSON without header shaping.
    Value(Value),
    NotFound,
    OtherError,
}
#[derive(Debug)]
struct Slot(Arc<AtomicUsize>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
#[derive(Debug)]
struct Received {
    outcome: Outcome,
    _slot: Arc<Slot>,
}
// Clones share the value and its admission slot. Retained replies continue to
// count against maximum_pending, including after the service has joined.
#[derive(Debug, Clone)]
pub struct Response(Arc<Received>);
impl Response {
    pub fn outcome(&self) -> &Outcome {
        &self.0.outcome
    }
}
pub(super) struct Job {
    path: String,
    reply: SyncSender<Result<Response, Error>>,
    cancel: Arc<AtomicBool>,
    deadline: Instant,
    slot: Arc<Slot>,
}
pub struct Request {
    result: Option<mpsc::Receiver<Result<Response, Error>>>,
    cancel: Pending,
    client: Client,
    deadline: Instant,
    slot: Option<Arc<Slot>>,
    done: bool,
}
impl Request {
    pub fn cancel(&self) {
        self.cancel.0.store(true, Ordering::Release);
    }
    fn check(&self) -> Result<(), Error> {
        self.client.check()?;
        if self.cancel.0.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if Instant::now() >= self.deadline {
            return Err(Error::Deadline);
        }
        Ok(())
    }
    pub fn try_result(&mut self) -> Option<Result<Response, Error>> {
        if self.done {
            return None;
        }
        let result = match self.check() {
            Err(e) => Some(Err(e)),
            Ok(()) => match self.result.as_ref().expect("pending generation").try_recv() {
                Ok(value) => Some(self.check().and(value)),
                Err(mpsc::TryRecvError::Empty) => None,
                Err(mpsc::TryRecvError::Disconnected) => Some(Err(Error::Worker)),
            },
        };
        if result.is_some() {
            self.done = true;
            self.cancel();
            self.result.take();
            self.slot.take();
        }
        result
    }
}
impl Client {
    pub fn generation_by_hash(&self, hash: &str) -> Result<Request, Error> {
        self.check_generation()?;
        if hash.len() > self.config.maximum_hash_bytes {
            return Err(Error::ResourceLimit);
        }
        self.generation_request(format!("/v3/generations/hash/{hash}"))
    }
    pub fn generation_by_height(&self, height: &BigInt) -> Result<Request, Error> {
        self.check_generation()?;
        if height.bits() > (self.config.maximum_number_digits as u64).saturating_mul(4) {
            return Err(Error::ResourceLimit);
        }
        // The native utility deliberately reads the previous generation.
        // Keep signed arbitrary-integer subtraction, including height zero.
        let previous = (height - BigInt::from(1)).to_string();
        if previous.len() > self.config.maximum_number_digits {
            return Err(Error::ResourceLimit);
        }
        self.generation_request(format!("/v3/generations/height/{previous}"))
    }
    fn check_generation(&self) -> Result<(), Error> {
        self.check()?;
        if self.chain != Chain::Aeternity {
            return Err(Error::Configuration);
        }
        if !self.has_nodes {
            return Err(Error::NoParents);
        }
        Ok(())
    }
    fn generation_request(&self, path: String) -> Result<Request, Error> {
        self.generation_slots
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.config.maximum_pending).then_some(n + 1)
            })
            .map_err(|_| Error::Busy)?;
        let slot = Arc::new(Slot(self.generation_slots.clone()));
        let deadline = Instant::now()
            .checked_add(self.config.lookup_timeout)
            .ok_or(Error::ResourceLimit)?;
        let (reply, result) = mpsc::sync_channel(1);
        let cancel = Pending(Arc::new(AtomicBool::new(false)));
        self.requests
            .try_send(super::Job::Generation(Job {
                path,
                reply,
                cancel: cancel.0.clone(),
                deadline,
                slot: slot.clone(),
            }))
            .map_err(|e| match e {
                TrySendError::Full(_) => Error::Busy,
                TrySendError::Disconnected(_) => Error::Closed,
            })?;
        Ok(Request {
            result: Some(result),
            cancel,
            client: self.clone(),
            deadline,
            slot: Some(slot),
            done: false,
        })
    }
}
async fn fetch(t: &transport::Transport, node: &Node, path: &str) -> Result<Outcome, Error> {
    let Some(reply) = t.response(node, path, None).await? else {
        return Ok(Outcome::NotFound);
    };
    if reply.status >= 400 {
        return Ok(Outcome::NotFound);
    }
    if reply.status != 200 {
        return Ok(Outcome::OtherError);
    }
    match serde_json::from_slice(&reply.body) {
        Ok(value) => Ok(Outcome::Value(value)),
        Err(e) if e.to_string().starts_with("recursion limit exceeded") => {
            Err(Error::ResourceLimit)
        }
        Err(_) => Ok(Outcome::OtherError),
    }
}
pub(super) fn run(
    runtime: &tokio::runtime::Runtime,
    t: &transport::Transport,
    node: Option<&Node>,
    stop: &AtomicBool,
    job: Job,
) {
    let result = match node {
        Some(node) => runtime.block_on(async {
            tokio::select! {
                biased;
                error = transport::cancelled(stop, &job.cancel, job.deadline) => Err(error),
                result = fetch(t, node, &job.path) => result,
            }
        }),
        None => Err(Error::NoParents),
    };
    let _ = job.reply.try_send(result.map(|outcome| {
        Response(Arc::new(Received {
            outcome,
            _slot: job.slot,
        }))
    }));
}
