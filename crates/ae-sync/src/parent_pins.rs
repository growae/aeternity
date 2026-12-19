// First-parent pin reads, aec_parent_connector/aehttpc_{aeternity,doge,btc},
// aeternity fa2a6d7. Network results become immutable execution inputs.
use ae_hyperchain::block::Pin;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
pub mod generation;
mod lookup;
pub mod posting;
pub(crate) mod transport;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Chain {
    Aeternity,
    Dogecoin,
    Bitcoin,
}
#[derive(Clone)]
pub struct Node {
    pub(crate) chain: Chain,
    origin: url::Url,
    pub(crate) credentials: Option<(Vec<u8>, Vec<u8>)>,
}
impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node")
            .field("chain", &self.chain)
            .finish_non_exhaustive()
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        use zeroize::Zeroize;
        if let Some((user, password)) = &mut self.credentials {
            user.zeroize();
            password.zeroize();
        }
    }
}
impl Node {
    // aehttpc:parse_node_url drops the path/query/fragment and does not decode
    // userinfo. A password may contain colons; split only its first separator.
    pub fn from_config_url(chain: Chain, value: &str) -> Result<Self, Error> {
        if value.len() > 4096 || value.bytes().any(|b| b <= 32 || b >= 127 || b == b'\\') {
            return Err(Error::Configuration);
        }
        let (scheme, rest) = if let Some(rest) = value.strip_prefix("//") {
            ("http", rest)
        } else {
            // Only the first segment can introduce a scheme. Colons in a
            // discarded path, query or fragment do not change the origin.
            match value.split_once(':') {
                Some((scheme, tail)) if !scheme.contains(['/', '?', '#']) => {
                    (scheme, tail.strip_prefix("//").ok_or(Error::Configuration)?)
                }
                _ => ("http", "localhost"),
            }
        };
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return Err(Error::Configuration);
        }
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        let (host, credentials) = match authority.rsplit_once('@') {
            Some((info, host)) => {
                let (user, password) = info.split_once(':').ok_or(Error::Configuration)?;
                if info.contains('@') {
                    return Err(Error::Configuration);
                }
                (
                    host,
                    Some((user.as_bytes().to_vec(), password.as_bytes().to_vec())),
                )
            }
            None => (authority, None),
        };
        if host.is_empty() {
            return Err(Error::Configuration);
        }
        let mut node = Self::new(chain, &format!("{scheme}://{host}"), Some((vec![], vec![])))?;
        node.credentials = credentials;
        Ok(node)
    }
    pub fn origin(&self) -> &url::Url {
        &self.origin
    }
    pub fn chain(&self) -> Chain {
        self.chain
    }
    pub fn new(
        chain: Chain,
        origin: &str,
        credentials: Option<(Vec<u8>, Vec<u8>)>,
    ) -> Result<Self, Error> {
        if origin.len() > 4096 || origin.bytes().any(|b| b <= 32 || b >= 127 || b == b'\\') {
            return Err(Error::Configuration);
        }
        let origin = url::Url::parse(origin).map_err(|_| Error::Configuration)?;
        if !matches!(origin.scheme(), "http" | "https")
            || origin.host().is_none()
            || origin.port_or_known_default().is_none_or(|p| p == 0)
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.path() != "/"
            || origin.query().is_some()
            || origin.fragment().is_some()
            || credentials
                .as_ref()
                .is_some_and(|(u, p)| u.len().saturating_add(p.len()) > 4096)
            || (chain == Chain::Dogecoin && credentials.is_none())
        {
            return Err(Error::Configuration);
        }
        Ok(Self {
            chain,
            origin,
            credentials,
        })
    }
}
#[derive(Debug, Clone)]
pub struct Config {
    pub request_timeout: Duration,
    pub lookup_timeout: Duration,
    pub maximum_pending: usize,
    pub maximum_hash_bytes: usize,
    pub maximum_header_bytes: usize,
    pub maximum_body_bytes: usize,
    pub maximum_payload_bytes: usize,
    pub maximum_number_digits: usize,
    pub maximum_block_transactions: usize,
    pub public_roots: bool,
    pub roots: Vec<Vec<u8>>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_secs(5),
            lookup_timeout: Duration::from_secs(30),
            maximum_pending: 16,
            maximum_hash_bytes: 4096,
            maximum_header_bytes: 16 * 1024,
            maximum_body_bytes: 4 * 1024 * 1024,
            maximum_payload_bytes: 4096,
            maximum_number_digits: 4096,
            maximum_block_transactions: 4096,
            public_roots: true,
            roots: vec![],
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Spawn,
    Closed,
    Busy,
    ResourceLimit,
    Deadline,
    Worker,
    NoParents,
    Redirect,
    Journal,
}
struct Lookup {
    hash: Vec<u8>,
    reply: SyncSender<Result<Option<Pin>, Error>>,
    cancel: Arc<AtomicBool>,
    deadline: Instant,
}
enum Job {
    Lookup(Lookup),
    Post(posting::Job),
    Generation(generation::Job),
}
struct Pending(Arc<AtomicBool>);
impl Drop for Pending {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}
#[derive(Clone)]
pub struct Client {
    requests: SyncSender<Job>,
    stopped: Arc<AtomicBool>,
    config: Arc<Config>,
    chain: Chain,
    has_nodes: bool,
    signing_network: Option<Arc<[u8]>>,
    durable_posts: bool,
    generation_slots: Arc<std::sync::atomic::AtomicUsize>,
}
// One bounded lookup. Dropping the receipt cancels queued or active work.
// Polling never waits for the parent service or its transport.
pub struct Request {
    result: mpsc::Receiver<Result<Option<Pin>, Error>>,
    cancel: Pending,
    client: Client,
    deadline: Instant,
    done: bool,
}
impl Request {
    pub fn try_result(&mut self) -> Option<Result<Option<Pin>, Error>> {
        if self.done {
            return None;
        }
        let result = match self.client.check() {
            Err(e) => Some(Err(e)),
            Ok(()) if Instant::now() >= self.deadline => Some(Err(Error::Deadline)),
            Ok(()) => match self.result.try_recv() {
                Ok(result) => Some(result),
                Err(mpsc::TryRecvError::Empty) => None,
                Err(mpsc::TryRecvError::Disconnected) => Some(Err(Error::Worker)),
            },
        };
        if let Some(result) = result {
            self.done = true;
            self.cancel.0.store(true, Ordering::Release);
            Some(self.client.check().and_then(|()| {
                if Instant::now() >= self.deadline {
                    Err(Error::Deadline)
                } else {
                    result
                }
            }))
        } else {
            None
        }
    }
}
impl Client {
    pub fn durable_posts(&self) -> bool {
        self.durable_posts
    }
    pub fn chain(&self) -> Result<Chain, Error> {
        self.check()?;
        Ok(self.chain)
    }
    pub fn signing_network(&self) -> Result<Option<Arc<[u8]>>, Error> {
        self.check()?;
        Ok(self.signing_network.clone())
    }
    // Nonblocking lifetime check, safe under a storage writer. Never performs I/O.
    pub fn check(&self) -> Result<(), Error> {
        if self.stopped.load(Ordering::Acquire) {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }
    // Synchronous capture; run on the import worker, never on an async event loop.
    pub fn fetch(&self, hash: &[u8]) -> Result<Option<Pin>, Error> {
        let mut request = self.request(hash)?;
        loop {
            if let Some(result) = request.try_result() {
                return result;
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
    pub fn request(&self, hash: &[u8]) -> Result<Request, Error> {
        self.check()?;
        if !self.has_nodes {
            return Err(Error::NoParents);
        }
        if hash.len() > self.config.maximum_hash_bytes {
            return Err(Error::ResourceLimit);
        }
        let deadline = Instant::now()
            .checked_add(self.config.lookup_timeout)
            .ok_or(Error::ResourceLimit)?;
        let (reply, result) = mpsc::sync_channel(1);
        let cancel = Pending(Arc::new(AtomicBool::new(false)));
        self.requests
            .try_send(Job::Lookup(Lookup {
                hash: hash.to_vec(),
                reply,
                cancel: cancel.0.clone(),
                deadline,
            }))
            .map_err(|e| match e {
                TrySendError::Full(_) => Error::Busy,
                TrySendError::Disconnected(_) => Error::Closed,
            })?;
        Ok(Request {
            result,
            cancel,
            client: self.clone(),
            deadline,
            done: false,
        })
    }
}
pub struct Service {
    client: Client,
    worker: Option<JoinHandle<()>>,
}
impl Service {
    pub fn spawn(nodes: Vec<Node>, config: Config) -> Result<Self, Error> {
        Self::spawn_with_signing(nodes, config, None)
    }
    pub fn spawn_with_signing(
        nodes: Vec<Node>,
        config: Config,
        signing: Option<posting::Signing>,
    ) -> Result<Self, Error> {
        let chain = nodes.first().ok_or(Error::Configuration)?.chain;
        Self::spawn_configured(chain, nodes, config, signing)
    }
    // A configured connector can start without hosts. Queries then fail as
    // operationally unavailable, never as an absent pin or a broadcast retry.
    pub fn spawn_configured(
        chain: Chain,
        nodes: Vec<Node>,
        config: Config,
        signing: Option<posting::Signing>,
    ) -> Result<Self, Error> {
        Self::spawn_inner(chain, nodes, config, signing, None)
    }
    // The service owns the exclusive journal writer until its thread joins.
    // Closed clients/receipts retain no writer lease and cannot bypass recovery.
    pub fn spawn_journalled(
        chain: Chain,
        nodes: Vec<Node>,
        config: Config,
        signing: Option<posting::Signing>,
        journal: posting::Journal,
    ) -> Result<Self, Error> {
        if journal.network.len() > 4096
            || (chain == Chain::Aeternity
                && signing
                    .as_ref()
                    .is_some_and(|s| s.network != journal.network))
        {
            return Err(Error::Configuration);
        }
        Self::spawn_inner(chain, nodes, config, signing, Some(journal))
    }
    fn spawn_inner(
        chain: Chain,
        nodes: Vec<Node>,
        config: Config,
        signing: Option<posting::Signing>,
        journal: Option<posting::Journal>,
    ) -> Result<Self, Error> {
        if signing.as_ref().is_some_and(|s| s.network.len() > 4096) {
            return Err(Error::Configuration);
        }
        if nodes.iter().any(|n| n.chain != chain)
            || nodes.len() > 32
            || !(1..=1024).contains(&config.maximum_pending)
            || !(1..=65536).contains(&config.maximum_hash_bytes)
            || !(512..=65536).contains(&config.maximum_header_bytes)
            || !(1024..=16 * 1024 * 1024).contains(&config.maximum_body_bytes)
            || !(1..=65536).contains(&config.maximum_payload_bytes)
            || !(1..=65536).contains(&config.maximum_number_digits)
            || config.maximum_block_transactions > 65536
            || config.request_timeout.is_zero()
            || config.request_timeout > Duration::from_secs(60)
            || config.lookup_timeout.is_zero()
            || config.lookup_timeout > Duration::from_secs(300)
            || config.roots.len() > 32
            || config.roots.iter().any(|r| r.len() > 65536)
        {
            return Err(Error::Configuration);
        }
        // Native pin calls use only [NodeSpec | _], with no majority or fallback.
        let node = nodes.into_iter().next();
        let has_nodes = node.is_some();
        let signing_network = signing.as_ref().map(|s| Arc::from(s.network.clone()));
        let durable_posts = journal.is_some();
        let mut journal = journal
            .map(posting::journal::Owner::start)
            .transpose()
            .map_err(|_| Error::Journal)?;
        let config = Arc::new(config);
        let transport = transport::Transport::new(config.clone())?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| Error::Spawn)?;
        let (requests, receiver) = mpsc::sync_channel::<Job>(config.maximum_pending);
        let stopped = Arc::new(AtomicBool::new(false));
        let stop = stopped.clone();
        let worker = thread::Builder::new().name("ae-parent-pin".into()).spawn(move || {
            struct End(Arc<AtomicBool>);
            impl Drop for End { fn drop(&mut self) { self.0.store(true, Ordering::Release); } }
            let _end = End(stop.clone());
            while !stop.load(Ordering::Acquire) {
                let job = match receiver.recv_timeout(Duration::from_millis(10)) {
                    Ok(job) => job,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                };
                match job {
                Job::Lookup(job) => {
                let value = if let Some(node) = &node { runtime.block_on(async {
                    tokio::select! {
                        biased;
                        error = transport::cancelled(&stop, &job.cancel, job.deadline) => Err(error),
                        result = lookup::fetch(&transport, node, &job.hash) => result,
                    }
                }) } else { Err(Error::NoParents) };
                let _ = job.reply.try_send(value);
                }
                Job::Post(job) => match &node {
                    Some(node) => posting::run(&runtime, &transport, node, signing.as_ref(), &stop, job, journal.as_mut()),
                    None => posting::unavailable(job),
                },
                Job::Generation(job) => generation::run(&runtime, &transport, node.as_ref(), &stop, job),
                }
            }
        }).map_err(|_| Error::Spawn)?;
        Ok(Self {
            client: Client {
                requests,
                stopped,
                config,
                chain,
                has_nodes,
                signing_network,
                durable_posts,
                generation_slots: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            },
            worker: Some(worker),
        })
    }
    pub fn client(&self) -> Client {
        self.client.clone()
    }
    pub fn stop(&self) {
        self.client.stopped.store(true, Ordering::Release);
    }
    pub fn shutdown(mut self) -> Result<(), Error> {
        self.stop();
        self.worker
            .take()
            .expect("pin worker")
            .join()
            .map_err(|_| Error::Worker)
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        self.stop();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
