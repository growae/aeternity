use super::*;
use ae_chain::instrumentation::{self, Counter};
use futures_util::FutureExt;
use std::{
    collections::BTreeMap,
    future::Future,
    panic::AssertUnwindSafe,
    sync::{Mutex, atomic::AtomicBool, mpsc},
};

const BODY_BYTES: usize = 2 << 20;
const PHASE: Duration = Duration::from_secs(10);

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(PHASE, future)
        .await
        .expect("bounded specification runtime phase")
}

pub(super) struct Gate {
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<mpsc::Receiver<()>>,
    pushes: AtomicU64,
    expired: AtomicBool,
}
impl instrumentation::Sink for Gate {
    fn event(&self, event: instrumentation::Event) {
        if event != instrumentation::Event::Counter(Counter::PoolPush, 1) {
            return;
        }
        self.pushes.fetch_add(1, Ordering::SeqCst);
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
            // This observation runs in the accepted admission worker. The
            // independent test owns release; no producer or database callback
            // is called from the gate. Timeout cannot count as a passing hold.
            if self.release.lock().unwrap().recv_timeout(PHASE).is_err() {
                self.expired.store(true, Ordering::SeqCst);
            }
        }
    }
    fn start(&self, _: instrumentation::Stage) -> Option<Box<dyn instrumentation::Span>> {
        None
    }
}
pub(super) struct Release(Option<mpsc::Sender<()>>);
impl Drop for Release {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

pub(super) fn hold_push() -> (Arc<Gate>, tokio::sync::oneshot::Receiver<()>, Release) {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (sender, receiver) = mpsc::channel();
    let gate = Arc::new(Gate {
        entered: Mutex::new(Some(entered)),
        release: Mutex::new(receiver),
        pushes: AtomicU64::new(0),
        expired: AtomicBool::new(false),
    });
    (gate, waiting, Release(Some(sender)))
}

struct Reply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}
async fn exchange(address: SocketAddr, path: &str, condition: Option<(&str, &str)>) -> Reply {
    bounded(async {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let condition = condition
            .map(|(name, value)| format!("{name}: {value}\r\n"))
            .unwrap_or_default();
        let raw = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{condition}\r\n"
        );
        socket.write_all(raw.as_bytes()).await.unwrap();
        let mut bytes = vec![];
        socket
            .take((BODY_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        assert!(bytes.len() <= BODY_BYTES);
        let mut fields = [httparse::EMPTY_HEADER; 64];
        let mut response = httparse::Response::new(&mut fields);
        let end = response.parse(&bytes).unwrap().unwrap();
        let status = response.code.unwrap();
        let mut headers = BTreeMap::new();
        for field in response.headers {
            assert!(
                headers
                    .insert(
                        field.name.to_ascii_lowercase(),
                        std::str::from_utf8(field.value).unwrap().to_owned()
                    )
                    .is_none()
            );
        }
        assert_eq!(headers["connection"], "close");
        let body = bytes[end..].to_vec();
        if status == 304 {
            assert!(!headers.contains_key("content-length"));
            assert!(body.is_empty());
        } else {
            assert_eq!(
                headers["content-length"].parse::<usize>().unwrap(),
                body.len()
            );
        }
        Reply {
            status,
            headers,
            body,
        }
    })
    .await
}

fn expected() -> (Vec<u8>, String) {
    let source = include_bytes!("../../../fixtures/erlang_http_specification.json");
    assert!(source.len() <= 32 << 20);
    let fixture: Value = serde_json::from_slice(source).unwrap();
    let version = hex::encode(env!("CARGO_PKG_VERSION"));
    let row = fixture["direct"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["effective_version_hex"] == version)
        .expect("independently captured build version");
    let hash = row["document"]["body_sha256"].as_str().unwrap();
    let stored = &fixture["bodies"][hash];
    let encoded = stored["hex"].as_str().unwrap();
    assert!(encoded.len() <= BODY_BYTES * 2);
    let body = hex::decode(encoded).unwrap();
    assert_eq!(body.len() as u64, stored["length"].as_u64().unwrap());
    assert_eq!(
        body.len() as u64,
        row["document"]["body_length"].as_u64().unwrap()
    );
    assert_eq!(hex::encode(ae_crypto::sha256(&body).0), hash);
    (
        body,
        format!("\"{}\"", row["etag_unquoted"].as_str().unwrap()),
    )
}

pub(super) fn held(
    parent: &node::Handle,
    workers: &workers::Handle,
    pool: &worker::Client,
    http: &ae_node::http::Handle,
    gate: &Gate,
) {
    let status = parent.status();
    assert!(
        status.running && !status.ready && !status.joined && status.failure.is_none(),
        "parent {status:?}"
    );
    let status = workers.status();
    assert!(
        status.running && !status.ready && !status.joined,
        "workers {status:?}"
    );
    let info = pool.info();
    assert!(
        info.running && !info.accepting && info.in_flight && !info.joined,
        "old pool {info:?}"
    );
    let status = http.status();
    assert!(
        status.running && !status.joined && status.failure.is_none(),
        "HTTP {status:?}"
    );
    assert!(!gate.expired.load(Ordering::SeqCst));
}

#[tokio::test]
async fn specification_remains_available_during_held_admission_replacement() {
    let lab = Lab::new();
    let prepared = prepare(lab.services(
        "on_demand",
        json!({"dev_mode":true,"offline_mode":true}),
        Default::default(),
    ));
    let database = prepared.configured().chain().database().clone();
    let transaction = transfer(prepared.configured());
    let transaction_hash = transaction.hash();
    let (expected_body, expected_tag) = expected();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut parent = running.handle();
    let mut release = None;
    let mut binding = None;
    let mut push = None;
    let mut restart = None;
    let mut http = None;
    let mut admission = None;
    let mut gate = None;
    let attempt = AssertUnwindSafe(async {
        bounded(async {
            while !parent.status().ready {
                assert!(parent.status().running && parent.status().failure.is_none());
                parent.changed().await.unwrap();
            }
        }).await;
        http = Some(bounded(running.listen_http(config())).await.unwrap());
        let server = http.as_ref().unwrap();
        let address = server.status().address;
        assert!(address.ip().is_loopback());
        let initial = exchange(address, "/api", None).await;
        assert_eq!(initial.status, 200);
        assert_eq!(initial.body, expected_body);
        assert_eq!(initial.headers["etag"], expected_tag);
        let path = "/v3/key-blocks/current/height";
        assert_eq!(exchange(address, path, None).await.status, 200);
        let chain = database.view().unwrap().status();
        let workers = parent.pow().unwrap().workers().unwrap();
        let generation = workers.status().admission_generation;
        let command_generation = parent.commands().unwrap().number;
        admission = Some(workers.bindings().admission.current().unwrap().client);
        let pool = admission.as_ref().unwrap();
        let submitted = pool.info().submitted;
        let (observer, waiting, guard) = hold_push();
        gate = Some(observer);
        release = Some(guard);
        let observation = gate.as_ref().unwrap();
        binding = Some(database.instrumentation().bind(observation.clone()).unwrap());
        // Normal Created push enqueues first, unlike force_push's caller-side
        // counter. The owned worker reaches the bounded observation gate.
        push = Some(pool.push(transaction, ae_mempool::pool::Event::Created, false).unwrap());
        bounded(waiting).await.unwrap();
        assert_eq!(pool.info().submitted, submitted + 1);
        assert!(pool.info().in_flight);
        restart = Some(workers.restart(workers::Child::Admission, generation).unwrap());
        // One fixed five-second held window leaves time to release the ten-
        // second gate on timeout/unwind. Recheck all three independently
        // published states; a delay is never used as a readiness barrier.
        tokio::time::timeout(Duration::from_secs(5), async {
            while parent.status().ready || workers.status().ready || pool.info().accepting {
                assert!(parent.status().running && parent.status().failure.is_none());
                tokio::task::yield_now().await;
            }
            held(&parent, &workers, pool, server, observation);
            let current = exchange(address, "/api?int-as-string=ignored", None).await;
            assert_eq!(current.status, 200);
            assert_eq!(current.body, expected_body);
            assert_eq!(current.headers["etag"], expected_tag);
            assert_eq!(current.headers["content-type"], "application/json");
            assert!(!current.headers.contains_key("x-ae-height"));
            held(&parent, &workers, pool, server, observation);
            let unchanged = exchange(address, "/api", Some(("If-None-Match", &expected_tag))).await;
            assert_eq!(unchanged.status, 304);
            assert!(unchanged.body.is_empty());
            assert_eq!(unchanged.headers["etag"], expected_tag);
            assert!(!unchanged.headers.contains_key("content-type"));
            held(&parent, &workers, pool, server, observation);
            let precondition = exchange(address, "/api", Some(("If-Match", "\"other\""))).await;
            assert_eq!(precondition.status, 412);
            assert!(precondition.body.is_empty());
            assert!(!precondition.headers.contains_key("content-type"));
            let unavailable = exchange(address, path, None).await;
            assert_eq!(unavailable.status, 503);
            assert_eq!(serde_json::from_slice::<Value>(&unavailable.body).unwrap(), json!({"reason":"Not yet started"}));
            held(&parent, &workers, pool, server, observation);
            assert_eq!(database.view().unwrap().status(), chain);
        }).await.expect("controlled unready window");
        drop(release.take());
        let accepted = bounded(push.take().unwrap()).await.unwrap();
        assert!(matches!(accepted.outcome, ae_mempool::pool::PushOutcome::Accepted { hash, inserted:true, event:ae_mempool::pool::Event::Created } if hash == transaction_hash));
        let replacement = bounded(restart.take().unwrap().wait()).await.unwrap();
        assert!(replacement > generation);
        bounded(async {
            while !parent.status().ready || parent.commands().is_none_or(|c| c.number <= command_generation) {
                assert!(parent.status().running && parent.status().failure.is_none());
                parent.changed().await.unwrap();
            }
        }).await;
        assert!(workers.status().ready);
        assert_eq!(workers.status().admission_generation, replacement);
        assert!(pool.info().joined && !pool.info().running);
        let replacement_pool = workers.bindings().admission.current().unwrap().client;
        assert!(!replacement_pool.same_worker(pool));
        assert_eq!(exchange(address, path, None).await.status, 200);
        let recovered = exchange(address, "/api", None).await;
        assert_eq!(recovered.status, 200);
        assert_eq!(recovered.body, expected_body);
        assert_eq!(recovered.headers["etag"], expected_tag);
        assert_eq!(database.view().unwrap().status(), chain);
        assert_eq!(database.pool_view().unwrap().location(transaction_hash).unwrap(), ae_mempool::pool::Location::Pool);
        assert_eq!(observation.pushes.load(Ordering::SeqCst), 1);
        assert!(!observation.expired.load(Ordering::SeqCst));
    }).catch_unwind().await;

    // Release before any joins on both success and assertion/timeout failure.
    // Shutdown drains accepted work and joins its real worker thread; leftover
    // receipt handles are consumed after that join before rethrowing a panic.
    drop(release.take());
    let exit = bounded(running.shutdown()).await.unwrap();
    let pending_push = match push.take() {
        Some(ticket) => Some(bounded(ticket).await),
        None => None,
    };
    let pending_restart = match restart.take() {
        Some(ticket) => Some(bounded(ticket.wait()).await),
        None => None,
    };
    drop(binding);
    assert!(exit.status().joined);
    if let Some(server) = &http {
        let status = server.status();
        assert!(status.joined && !status.running && status.active == 0);
    }
    if let Some(pool) = &admission {
        assert!(pool.info().joined && !pool.info().running);
    }
    match attempt {
        Ok(()) => {
            assert!(exit.status().failure.is_none());
            assert!(pending_push.is_none() && pending_restart.is_none());
            assert!(!gate.unwrap().expired.load(Ordering::SeqCst));
        }
        Err(panic) => std::panic::resume_unwind(panic),
    }
}
