use super::*;
use ae_chain::instrumentation::{self, Counter};
use std::sync::{Mutex, mpsc};

// Stall the real pool at its existing admission observation, after the HTTP
// job has handed off its ticket and before storage commits. No production
// test hook, fake sink for the transaction, or replay of the push is involved.
struct Gate {
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<mpsc::Receiver<()>>,
    observations: Mutex<Vec<Counter>>,
    pushes: AtomicU64,
    expired: std::sync::atomic::AtomicBool,
}
impl instrumentation::Sink for Gate {
    fn event(&self, event: instrumentation::Event) {
        if let instrumentation::Event::Counter(
            counter @ (Counter::PoolPush | Counter::PoolPushIgnore | Counter::PoolPushError),
            1,
        ) = event
        {
            self.observations.lock().unwrap().push(counter);
        }
        if event != instrumentation::Event::Counter(Counter::PoolPush, 1) {
            return;
        }
        self.pushes.fetch_add(1, Ordering::SeqCst);
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
            // Bounded fault injection; the test owns release independently of
            // the producer. Unwinding the test also releases the worker.
            if self
                .release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .is_err()
            {
                self.expired.store(true, Ordering::SeqCst);
            }
        }
    }
    fn start(&self, _: instrumentation::Stage) -> Option<Box<dyn instrumentation::Span>> {
        None
    }
}
struct Release(Option<mpsc::Sender<()>>);
impl Drop for Release {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            let _ = sender.send(());
        }
    }
}

pub(super) async fn receive(socket: &mut TcpStream) -> (u16, Value) {
    let mut bytes = vec![];
    within(socket.read_to_end(&mut bytes)).await.unwrap();
    let mut fields = [httparse::EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut fields);
    let end = response.parse(&bytes).unwrap().unwrap();
    let length = response
        .headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case("content-length"))
        .unwrap();
    assert_eq!(
        std::str::from_utf8(length.value)
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        bytes.len() - end
    );
    (
        response.code.unwrap(),
        serde_json::from_slice(&bytes[end..]).unwrap(),
    )
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Timeout,
    Reset,
    HalfClose,
    Replace,
}
async fn exercise(fault: Fault) {
    for persist in [false, true] {
        let lab = Lab::new();
        let prepared = construction::prepared(&lab, persist, false, &construction::initial());
        let tx = transfer(prepared.configured());
        let db = prepared.configured().chain().database().clone();
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        let mut cfg = Config {
            target: if persist {
                Target::RosettaOffline
            } else {
                Target::Rosetta
            },
            groups: ["Construction".into()].into(),
            timeout: Duration::from_secs(2),
            ..config()
        };
        cfg.submissions.requests = 1;
        cfg.submissions.updates = 1;
        let server = running.listen_http(cfg).await.unwrap();
        let address = server.status().address;
        let workers = handle.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let before = pool.info().submitted;
        let chain = db.view().unwrap().status();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (release, receiver) = mpsc::channel();
        let gate = Arc::new(Gate {
            entered: Mutex::new(Some(entered)),
            release: Mutex::new(receiver),
            observations: Mutex::new(vec![]),
            pushes: AtomicU64::new(0),
            expired: std::sync::atomic::AtomicBool::new(false),
        });
        let binding = db.instrumentation().bind(gate.clone()).unwrap();
        let release = Release(Some(release));
        let input = body(&tx).to_string();
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("POST /construction/submit HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{input}",input.len()).as_bytes()).await.unwrap();
        within(waiting).await.unwrap();
        assert_eq!(pool.info().submitted, before + 1);
        assert!(pool.info().in_flight);
        let mut restart = None;
        let generation = workers.status().admission_generation;
        let commands = handle.commands().unwrap().number;
        match fault {
            Fault::Timeout => {
                assert_eq!(
                    receive(&mut socket).await,
                    (500, json!({"reason":"Internal server error"}))
                );
                // HTTP cannot claim rejection: the admitted mutation remains
                // in flight and will commit after the deadline has expired.
                assert!(pool.info().in_flight);
            }
            Fault::Reset => {
                // FIN alone is a legal write half-close. Force RST so the
                // transport actually observes cancellation while work runs.
                #[allow(deprecated)]
                socket.set_linger(Some(Duration::ZERO)).unwrap();
                drop(socket);
                within(async {
                    while server.status().active != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                // The canceled consumer must not free the blocking job's
                // admission until its accepted ticket finishes.
                assert_eq!(
                    post(address, "/construction/submit", &json!({})).await.0,
                    503
                );
                socket = TcpStream::connect(address).await.unwrap();
            }
            Fault::HalfClose => {
                socket.shutdown().await.unwrap();
                assert_eq!(
                    post(address, "/construction/submit", &json!({})).await.0,
                    503
                );
            }
            Fault::Replace => {
                restart = Some(
                    workers
                        .restart(ae_sync::runtime::workers::Child::Admission, generation)
                        .unwrap(),
                );
                within(async {
                    while pool.info().accepting {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                assert!(pool.info().in_flight);
            }
        }
        assert_eq!(gate.pushes.load(Ordering::SeqCst), 1);
        drop(release);
        if matches!(fault, Fault::HalfClose | Fault::Replace) {
            assert_eq!(
                receive(&mut socket).await,
                (
                    200,
                    json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())}})
                )
            );
        }
        drop(socket);
        if let Some(restart) = restart {
            within(restart.wait()).await.unwrap();
            within(async {
                while !handle.status().ready
                    || handle.commands().is_none_or(|c| c.number <= commands)
                {
                    handle.changed().await.unwrap();
                }
            })
            .await;
        }
        let current = workers.bindings().admission.current().unwrap().client;
        assert_eq!(current.same_worker(&pool), !matches!(fault, Fault::Replace));
        assert_eq!(pool.info().submitted, before + 1);
        // This query is ordered behind the accepted mutation. Both stores
        // retain one membership even when no HTTP success was delivered.
        let inspection = current.inspection().unwrap().await.unwrap();
        assert_eq!(inspection.active + inspection.visited, 1);
        assert_eq!(
            db.pool_view().unwrap().location(tx.hash()).unwrap(),
            ae_mempool::pool::Location::Pool
        );
        assert_eq!(db.view().unwrap().status(), chain);
        assert_eq!(gate.pushes.load(Ordering::SeqCst), 1);
        // A hidden rebind/retry could be rejected as a duplicate and leave
        // both successful-push and membership counts unchanged. Include the
        // ignore/error observations, across both worker generations.
        assert_eq!(*gate.observations.lock().unwrap(), vec![Counter::PoolPush]);
        assert!(!gate.expired.load(Ordering::SeqCst));
        // Fresh work recovers capacity and follows ordinary duplicate policy.
        within(async {
            loop {
                let response = post(address, "/construction/submit", &json!({})).await;
                if response.0 == 400 {
                    break;
                }
                assert_eq!(response.0, 503);
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(
            post(address, "/construction/submit", &body(&tx)).await,
            rejected()
        );
        assert_eq!(gate.pushes.load(Ordering::SeqCst), 1);
        assert_eq!(
            *gate.observations.lock().unwrap(),
            vec![Counter::PoolPush, Counter::PoolPushIgnore]
        );
        drop(binding);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(server.status().joined);
    }
}

#[tokio::test]
async fn accepted_submission_timeout_does_not_reject_or_repeat_the_mutation() {
    exercise(Fault::Timeout).await;
}
#[tokio::test]
async fn accepted_submission_reset_retains_admission_until_completion() {
    exercise(Fault::Reset).await;
}
#[tokio::test]
async fn accepted_submission_write_half_close_still_receives_success() {
    exercise(Fault::HalfClose).await;
}
#[tokio::test]
async fn accepted_submission_owner_replacement_never_rebinds_the_mutation() {
    exercise(Fault::Replace).await;
}
