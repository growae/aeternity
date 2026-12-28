// aesc_session_noise, aeternity fa2a6d7. Copyright (c) 2017, aeternity developers.
// ISC notice: LICENSE.
use crate::{
    codec::Message,
    noise::session::{Received, Session},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep, timeout_at},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Initiator {
    Any,
    Exact([u8; 32]),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    Open {
        responder: [u8; 32],
        initiator: Initiator,
        port: u16,
    },
    Reestablish {
        chain: [u8; 32],
        channel: [u8; 32],
        port: u16,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Query {
    Open {
        chain: [u8; 32],
        initiator: [u8; 32],
        responder: [u8; 32],
        port: u16,
    },
    Reestablish {
        chain: [u8; 32],
        channel: [u8; 32],
        port: u16,
    },
}
impl Query {
    fn from_frame(frame: &Received, port: u16) -> Result<Self, Error> {
        let id = |v: &[u8]| v.try_into().map_err(|_| Error::Protocol);
        match frame.message().map_err(|_| Error::Protocol)? {
            Message::ChannelOpen(m) => Ok(Self::Open {
                chain: id(m.chain_hash)?,
                initiator: id(m.initiator)?,
                responder: id(m.responder)?,
                port,
            }),
            Message::ChannelReestablish(m) => Ok(Self::Reestablish {
                chain: id(m.chain_hash)?,
                channel: id(m.channel_id)?,
                port,
            }),
            _ => Err(Error::Protocol),
        }
    }
    fn matches(self, key: Key) -> bool {
        match (self, key) {
            (
                Self::Open {
                    initiator: i,
                    responder: r,
                    port: p,
                    ..
                },
                Key::Open {
                    initiator,
                    responder,
                    port,
                },
            ) => {
                r == responder
                    && p == port
                    && (initiator == Initiator::Any || initiator == Initiator::Exact(i))
            }
            (
                Self::Reestablish {
                    chain: c,
                    channel: h,
                    port: p,
                },
                Key::Reestablish {
                    chain,
                    channel,
                    port,
                },
            ) => c == chain && h == channel && p == port,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Closed,
    Capacity,
    Timeout,
    CannotLocate,
    Protocol,
    WrongOwner,
    Taken,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    Taken,
    InvalidAttach,
}

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub registrations: usize,
    pub pending_routes: usize,
    pub attach_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            registrations: 1024,
            pending_routes: 64,
            attach_timeout: Duration::from_secs(5),
        }
    }
}

struct Entry {
    key: Key,
    requests: mpsc::Sender<Request>,
}
struct State {
    entries: HashMap<u64, Entry>,
    next: u64,
    closed: bool,
}
struct Shared {
    state: Mutex<State>,
    stop: watch::Sender<bool>,
    slots: Arc<Semaphore>,
    config: Config,
}
#[derive(Clone)]
pub struct Router(Arc<Shared>);

// Registration belongs to the channel actor, not to the socket acceptor.
pub struct Registration {
    shared: Arc<Shared>,
    id: u64,
    requests: Option<mpsc::Receiver<Request>>,
}
enum Reply {
    Reject(Rejection),
    Accept(oneshot::Sender<Attached>),
}
pub struct Request {
    registry: Weak<Shared>,
    owner: u64,
    query: Query,
    reply: Option<oneshot::Sender<Reply>>,
}
impl Request {
    pub fn query(&self) -> Query {
        self.query
    }
    pub fn reject(mut self, reason: Rejection) {
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(Reply::Reject(reason));
        }
    }
}
impl Drop for Request {
    fn drop(&mut self) {
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(Reply::Reject(Rejection::Taken));
        }
    }
}

pub struct Attached {
    pub session: Session,
    pub first: Received,
}
pub struct PendingAttachment(oneshot::Receiver<Attached>);
impl PendingAttachment {
    pub async fn wait(self) -> Result<Attached, Error> {
        self.0.await.map_err(|_| Error::Closed)
    }
}

impl Router {
    pub fn new(config: Config) -> Result<Self, Error> {
        if !(1..=65_536).contains(&config.registrations)
            || !(1..=65_536).contains(&config.pending_routes)
            || config.attach_timeout.is_zero()
            || Instant::now().checked_add(config.attach_timeout).is_none()
        {
            return Err(Error::Configuration);
        }
        Ok(Self(Arc::new(Shared {
            state: Mutex::new(State {
                entries: HashMap::new(),
                next: 0,
                closed: false,
            }),
            stop: watch::channel(false).0,
            slots: Arc::new(Semaphore::new(config.pending_routes)),
            config,
        })))
    }
    pub fn register(&self, key: Key) -> Result<Registration, Error> {
        let mut s = self.0.state.lock().map_err(|_| Error::Closed)?;
        if s.closed {
            return Err(Error::Closed);
        }
        if s.entries.len() >= self.0.config.registrations {
            return Err(Error::Capacity);
        }
        let id = s.next;
        let next = id.checked_add(1).ok_or(Error::Capacity)?;
        s.entries.try_reserve(1).map_err(|_| Error::Capacity)?;
        let (tx, rx) = mpsc::channel(1);
        s.entries.insert(id, Entry { key, requests: tx });
        s.next = next;
        Ok(Registration {
            shared: self.0.clone(),
            id,
            requests: Some(rx),
        })
    }
    pub fn close(&self) {
        if let Ok(mut s) = self.0.state.lock() {
            s.closed = true;
            s.entries.clear();
        }
        self.0.stop.send_replace(true);
    }
    fn candidates(&self, query: Query) -> Result<Vec<(u64, mpsc::Sender<Request>)>, Error> {
        let s = self.0.state.lock().map_err(|_| Error::Closed)?;
        if s.closed {
            return Err(Error::Closed);
        }
        let mut matches = Vec::new();
        matches
            .try_reserve_exact(s.entries.len())
            .map_err(|_| Error::Capacity)?;
        for (&id, entry) in &s.entries {
            if query.matches(entry.key) {
                matches.push((id, entry.requests.clone()));
            }
        }
        match query {
            Query::Open { .. } => matches.sort_unstable_by_key(|(id, _)| {
                let exact = matches!(
                    s.entries[id].key,
                    Key::Open {
                        initiator: Initiator::Exact(_),
                        ..
                    }
                );
                (std::cmp::Reverse(exact), std::cmp::Reverse(*id))
            }),
            Query::Reestablish { .. } => matches.sort_unstable_by_key(|(id, _)| *id),
        }
        Ok(matches)
    }
    // The actor checks attachment eligibility before accepting, then validates the
    // first channel message after receiving it. Routing alone never authenticates
    // a participant, accepts a chain state or increments a live-FSM count.
    pub async fn route(
        &self,
        session: Session,
        first: Received,
        port: u16,
        deadline: Instant,
    ) -> Result<(), Error> {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        if first.generation() != session.generation() {
            return Err(Error::Protocol);
        }
        let query = Query::from_frame(&first, port)?;
        let _slot = self
            .0
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let mut stop = self.0.stop.subscribe();
        if *stop.borrow() {
            return Err(Error::Closed);
        }
        tokio::select! {
            _ = stop.changed() => Err(Error::Closed),
            r = timeout_at(deadline, self.route_inner(query, session, first, deadline)) => r.map_err(|_| Error::Timeout)?,
        }
    }
    async fn route_inner(
        &self,
        query: Query,
        session: Session,
        first: Received,
        deadline: Instant,
    ) -> Result<(), Error> {
        let mut retries = 5;
        loop {
            let mut raced = false;
            for (owner, requests) in self.candidates(query)? {
                let (reply, receive) = oneshot::channel();
                let request = Request {
                    registry: Arc::downgrade(&self.0),
                    owner,
                    query,
                    reply: Some(reply),
                };
                let limit = deadline.min(
                    Instant::now()
                        .checked_add(self.0.config.attach_timeout)
                        .ok_or(Error::Configuration)?,
                );
                let response = timeout_at(limit, async {
                    if requests.send(request).await.is_err() {
                        return Reply::Reject(Rejection::Taken);
                    }
                    receive.await.unwrap_or(Reply::Reject(Rejection::Taken))
                })
                .await
                .map_err(|_| Error::Timeout)?;
                if Instant::now() >= limit {
                    return Err(Error::Timeout);
                }
                match response {
                    Reply::Reject(Rejection::Taken) => raced = true,
                    Reply::Reject(Rejection::InvalidAttach) => {}
                    Reply::Accept(deliver) => {
                        let s = self.0.state.lock().map_err(|_| Error::Closed)?;
                        if s.closed {
                            return Err(Error::Closed);
                        }
                        if Instant::now() >= deadline {
                            return Err(Error::Timeout);
                        }
                        return deliver
                            .send(Attached { session, first })
                            .map_err(|_| Error::Closed);
                    }
                }
            }
            if raced {
                tokio::task::yield_now().await;
            } else if retries == 0 {
                return Err(Error::CannotLocate);
            } else {
                retries -= 1;
                sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

impl Registration {
    pub(crate) fn is_live(&self) -> bool {
        self.shared
            .state
            .lock()
            .is_ok_and(|state| !state.closed && state.entries.contains_key(&self.id))
    }

    pub async fn receive(&mut self) -> Option<Request> {
        match &mut self.requests {
            Some(rx) => rx.recv().await,
            None => None,
        }
    }
    pub(crate) fn check_request(&self, request: &Request) -> Result<(), Error> {
        if request.owner != self.id || !request.registry.ptr_eq(&Arc::downgrade(&self.shared)) {
            return Err(Error::WrongOwner);
        }
        if request
            .reply
            .as_ref()
            .is_none_or(oneshot::Sender::is_closed)
        {
            return Err(Error::Closed);
        }
        Ok(())
    }
    pub fn accept(&mut self, mut request: Request) -> Result<PendingAttachment, Error> {
        self.check_request(&request)?;
        let mut s = self.shared.state.lock().map_err(|_| Error::Closed)?;
        if s.closed {
            return Err(Error::Closed);
        }
        if s.entries.remove(&self.id).is_none() {
            return Err(Error::Taken);
        }
        drop(s);
        // Retire all stale queued attempts before the channel actor takes the
        // connection. They retry candidate discovery instead of waiting on it.
        self.requests = None;
        let (deliver, receive) = oneshot::channel();
        request
            .reply
            .take()
            .ok_or(Error::Closed)?
            .send(Reply::Accept(deliver))
            .map_err(|_| Error::Closed)?;
        Ok(PendingAttachment(receive))
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .remove(&self.id);
    }
}

#[cfg(test)]
mod tests;
