use super::*;
use ae_chain::instrumentation::{self, Counter};
use std::sync::Mutex;

#[derive(Default)]
struct Observations(Mutex<Vec<Counter>>);
impl instrumentation::Sink for Observations {
    fn event(&self, event: instrumentation::Event) {
        if let instrumentation::Event::Counter(
            counter @ (Counter::PoolPush | Counter::PoolPushIgnore | Counter::PoolPushError),
            1,
        ) = event
        {
            self.0.lock().unwrap().push(counter);
        }
    }
    fn start(&self, _: instrumentation::Stage) -> Option<Box<dyn instrumentation::Span>> {
        None
    }
}

#[derive(Clone, Copy, Debug)]
enum Completion {
    Deliver,
    Disconnect,
    WriteTimeout,
    ListenerShutdown,
}

async fn exercise(completion: Completion) {
    for persist in [false, true] {
        let lab = Lab::new();
        let prepared = construction::prepared(&lab, persist, false, &construction::initial());
        let tx = transfer(prepared.configured());
        let database = prepared.configured().chain().database().clone();
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut parent = running.handle();
        ready(&mut parent).await;
        let mut cfg = Config {
            target: if persist {
                Target::RosettaOffline
            } else {
                Target::Rosetta
            },
            groups: ["Construction".into()].into(),
            timeout: Duration::from_millis(500),
            ..config()
        };
        cfg.submissions.requests = 1;
        cfg.submissions.updates = 1;
        let mut held = cfg.output_probe.hold_next();
        let server = running.listen_http(cfg).await.unwrap();
        let address = server.status().address;
        let workers = parent.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let before = pool.info().submitted;
        let chain = database.view().unwrap().status();
        let observations = Arc::new(Observations::default());
        let binding = database
            .instrumentation()
            .bind(observations.clone())
            .unwrap();
        let input = body(&tx).to_string();
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("POST /construction/submit HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{input}", input.len()).as_bytes()).await.unwrap();

        // This gate is inside the normal output deadline, after the real
        // submission has completed. It neither fakes a commit nor a response.
        assert_eq!(within(held.entered()).await.unwrap(), 200);
        assert_eq!(pool.info().submitted, before + 1);
        assert_eq!(
            database.pool_view().unwrap().location(tx.hash()).unwrap(),
            ae_mempool::pool::Location::Pool
        );
        assert_eq!(database.view().unwrap().status(), chain);
        assert_eq!(*observations.0.lock().unwrap(), vec![Counter::PoolPush]);
        assert_eq!(
            post(address, "/construction/submit", &json!({})).await.0,
            503
        );
        // One active connection is also the initial state, before the
        // competing request is accepted. Observe both acceptances and the
        // completed 503 before cancelling the one held response.
        within(async {
            loop {
                let status = server.status();
                assert!(status.failure.is_none(), "{status:?}");
                assert_eq!(status.cancelled, 0);
                if status.accepted == 2 && status.completed == 1 {
                    assert_eq!(status.active, 1);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;

        match completion {
            Completion::Deliver => {
                assert!(held.release());
                assert_eq!(
                    lifecycle::receive(&mut socket).await,
                    (
                        200,
                        json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash, tx.hash().as_ref())}})
                    )
                );
            }
            Completion::Disconnect => {
                // A client can stop waiting after the commit and before any
                // response bytes. The service must not compensate or retry.
                drop(socket);
                assert!(held.release());
                socket = TcpStream::connect(address).await.unwrap();
            }
            Completion::WriteTimeout => {
                within(held.cancelled()).await;
                let mut bytes = Vec::new();
                within(socket.read_to_end(&mut bytes)).await.unwrap();
                assert!(bytes.is_empty());
            }
            Completion::ListenerShutdown => {
                server.request_shutdown();
                within(held.cancelled()).await;
                within(async {
                    while !server.status().joined {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                let mut bytes = Vec::new();
                within(socket.read_to_end(&mut bytes)).await.unwrap();
                assert!(bytes.is_empty());
                assert_eq!(server.status().accepted, 2);
                assert_eq!(server.status().completed, 1);
                assert_eq!(server.status().active, 0);
                assert_eq!(server.status().cancelled, 1);
            }
        }
        drop(socket);
        let inspection = pool.inspection().unwrap().await.unwrap();
        assert_eq!(inspection.active + inspection.visited, 1);
        // The ordered inspection is the only additional worker request.
        assert_eq!(pool.info().submitted, before + 2);
        assert_eq!(*observations.0.lock().unwrap(), vec![Counter::PoolPush]);
        assert_eq!(
            database.pool_view().unwrap().location(tx.hash()).unwrap(),
            ae_mempool::pool::Location::Pool
        );
        assert_eq!(database.view().unwrap().status(), chain);
        if !matches!(completion, Completion::ListenerShutdown) {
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
            assert_eq!(
                *observations.0.lock().unwrap(),
                vec![Counter::PoolPush, Counter::PoolPushIgnore]
            );
        }
        drop(binding);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(server.status().joined);
        drop((parent, workers, pool, database));
        if persist {
            let reopened = construction::prepared(&lab, true, false, &construction::initial());
            assert_eq!(
                reopened
                    .configured()
                    .chain()
                    .database()
                    .pool_view()
                    .unwrap()
                    .location(tx.hash())
                    .unwrap(),
                ae_mempool::pool::Location::Pool
            );
            assert_eq!(
                reopened
                    .configured()
                    .chain()
                    .database()
                    .view()
                    .unwrap()
                    .status(),
                chain
            );
        }
    }
}

#[tokio::test]
async fn committed_submission_retains_admission_until_its_response_is_delivered() {
    exercise(Completion::Deliver).await;
}
#[tokio::test]
async fn committed_submission_survives_client_disconnect_without_retry() {
    exercise(Completion::Disconnect).await;
}
#[tokio::test]
async fn committed_submission_survives_response_write_timeout_without_retry() {
    exercise(Completion::WriteTimeout).await;
}
#[tokio::test]
async fn committed_submission_survives_owned_listener_shutdown_without_retry() {
    exercise(Completion::ListenerShutdown).await;
}
