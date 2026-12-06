use super::*;
#[path = "submission/lifecycle.rs"]
mod lifecycle;
#[cfg(feature = "test-support")]
#[path = "submission/post_commit.rs"]
mod post_commit;

fn body(tx: &ae_mempool::pool::Signed) -> Value {
    json!({"network_identifier":{"blockchain":"aeternity","network":"deliberately-ignored"},"signed_transaction":api::encode(ApiType::Transaction,&tx.encode())})
}
fn rejected() -> (u16, Value) {
    (
        500,
        json!({"code":5,"message":"Specified transaction not found","retriable":true}),
    )
}

#[tokio::test]
async fn submit_admits_once_rejects_duplicates_and_tracks_worker_replacement_in_both_stores() {
    for persist in [false, true] {
        let lab = Lab::new();
        let prepared = construction::prepared(&lab, persist, false, &construction::initial());
        let tx = transfer(prepared.configured());
        let mut settings = commands(&lab);
        if let node::Settings::OnDemand(s) = &mut settings {
            s.config.workers.pool.policy.allow_reentry = true;
        }
        let mut running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running
            .listen_http(Config {
                target: if persist {
                    Target::RosettaOffline
                } else {
                    Target::Rosetta
                },
                groups: ["Construction".into()].into(),
                ..config()
            })
            .await
            .unwrap();
        let address = server.status().address;
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let count = pool.info().submitted;
        assert_eq!(
            post(address, "/construction/submit", &json!({})).await.0,
            400
        );
        let mut malformed = body(&tx);
        malformed["signed_transaction"] = json!("bad");
        assert_eq!(
            post(address, "/construction/submit", &malformed).await,
            (500, json!({"reason":"Internal server error"}))
        );
        assert_eq!(pool.info().submitted, count);
        let expected = (
            200,
            json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())}}),
        );
        assert_eq!(
            post(address, "/construction/submit", &body(&tx)).await,
            expected
        );
        assert_eq!(pool.info().submitted, count + 1);
        assert_eq!(
            post(address, "/construction/submit", &body(&tx)).await,
            rejected()
        );
        assert_eq!(pool.info().submitted, count + 2);
        pool.delete(tx.hash()).unwrap().await.unwrap();
        let generation = workers.status().admission_generation;
        let command_generation = h.commands().unwrap().number;
        workers
            .restart(ae_sync::runtime::workers::Child::Admission, generation)
            .unwrap()
            .wait()
            .await
            .unwrap();
        within(async {
            loop {
                assert!(h.status().running && h.status().failure.is_none());
                if h.status().ready && h.commands().is_some_and(|c| c.number > command_generation) {
                    break;
                }
                h.changed().await.unwrap();
            }
        })
        .await;
        let replacement = workers.bindings().admission.current().unwrap().client;
        assert!(!replacement.same_worker(&pool));
        let count = replacement.info().submitted;
        assert_eq!(
            post(address, "/construction/submit", &body(&tx)).await,
            expected
        );
        assert_eq!(replacement.info().submitted, count + 1);
        let done = h
            .commands()
            .unwrap()
            .client
            .submit(Command::Blocks {
                count: 2,
                kind: Kind::Any,
            })
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(done.result.as_ref().unwrap().command.result.is_ok());
        let count = replacement.info().submitted;
        assert_eq!(
            post_height(address, "/construction/submit", &body(&tx), Some("1")).await,
            rejected()
        );
        assert_eq!(replacement.info().submitted, count + 1);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(server.status().joined);
    }
}

#[tokio::test]
async fn submit_reserves_capacity_before_body_and_uses_created_nonce_policy() {
    let lab = Lab::new();
    let prepared = construction::prepared(&lab, false, false, &construction::initial());
    let high = transfer_with_nonce(prepared.configured(), 6);
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let mut cfg = Config {
        target: Target::Rosetta,
        groups: ["Construction".into()].into(),
        ..config()
    };
    cfg.submissions.requests = 1;
    let server = running.listen_http(cfg).await.unwrap();
    let address = server.status().address;
    let pool = h
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let count = pool.info().submitted;
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(b"POST /construction/submit HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 200\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    let mut interim = [0; 25];
    within(socket.read_exact(&mut interim)).await.unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    assert_eq!(
        post(address, "/construction/submit", &body(&high)).await.0,
        503
    );
    assert_eq!(pool.info().submitted, count);
    drop(socket);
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
    assert_eq!(pool.info().submitted, count);
    assert_eq!(
        post(address, "/construction/submit", &body(&high)).await,
        rejected()
    );
    assert_eq!(pool.info().submitted, count + 1);
    // The same bytes pass peer policy; HTTP must select the stricter Created event.
    pool.push(high, ae_mempool::pool::Event::Received, false)
        .unwrap()
        .await
        .unwrap();
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(server.status().joined);
}
