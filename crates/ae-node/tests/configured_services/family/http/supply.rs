use super::*;
use ae_node::http::Target;

fn listener() -> Config {
    Config {
        target: Target::Internal,
        groups: ["debug".into()].into(),
        ..config()
    }
}
fn genesis() -> Value {
    json!({"accounts":1_000_000_000_000_000_000u64,"channels":0,"contracts":0,"contract_oracles":0,"oracles":0,"oracle_queries":0,"locked":0,"auctions":0,"pending_rewards":0,"total":1_000_000_000_000_000_000u64})
}
#[tokio::test]
async fn token_supply_http_genesis_and_debug_gate_work_for_pow_and_on_demand_in_both_stores() {
    for persist in [false, true] {
        for kind in ["pow_cuckoo", "on_demand"] {
            let lab = Lab::new();
            let p = internal::prepared_family(&lab, persist, true, kind);
            let db = p.configured().chain().database().clone();
            let initial = db.view().unwrap().status();
            let settings = if kind == "pow_cuckoo" {
                cuckoo(&lab)
            } else {
                commands(&lab)
            };
            let mut running = p.launch(settings, || Ok(Default::default())).unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let server = running.listen_http(listener()).await.unwrap();
            let address = server.status().address;
            for version in ["v2", "v3"] {
                for strings in [false, true] {
                    let mut expected = genesis();
                    if version == "v3" && strings {
                        for value in expected.as_object_mut().unwrap().values_mut() {
                            *value = json!(value.to_string());
                        }
                    }
                    let (code, headers, body) = get(
                        address,
                        &format!("/{version}/debug/token-supply/height/0?int-as-string={strings}"),
                    )
                    .await;
                    assert_eq!((code, body), (200, expected));
                    assert_eq!(headers["x-ae-height"], "0");
                    assert_eq!(
                        headers["access-control-allow-origin"],
                        "https://client.example"
                    );
                }
            }
            assert_eq!(
                get(address, "/v3/debug/token-supply/height/1").await.2,
                json!({"reason":"Chain too short"})
            );
            assert_eq!(db.view().unwrap().status(), initial);
            within(running.shutdown()).await.unwrap();
            drop(h);
            drop(db);
            let p = internal::prepared_family(&lab, persist, false, kind);
            let settings = if kind == "pow_cuckoo" {
                cuckoo(&lab)
            } else {
                commands(&lab)
            };
            let mut running = p.launch(settings, || Ok(Default::default())).unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let server = running.listen_http(listener()).await.unwrap();
            assert_eq!(request(server.status().address,"GET /v3/debug/token-supply/height/bad?ignored=%zz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.0,403);
            within(running.shutdown()).await.unwrap();
        }
    }
}

#[tokio::test]
async fn token_supply_http_historical_rewards_and_gc_preserve_version_errors_in_both_stores() {
    for persist in [false, true] {
        let lab = Lab::new();
        let p = internal::prepared(&lab, persist, true);
        let db = p.configured().chain().database().clone();
        let mut settings = commands(&lab);
        if let node::Settings::OnDemand(s) = &mut settings {
            s.config.workers.gc.as_mut().unwrap().policy.enabled = true;
        }
        let mut running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running.listen_http(listener()).await.unwrap();
        let address = server.status().address;
        h.commands()
            .unwrap()
            .client
            .submit(Command::Blocks {
                count: 2,
                kind: Kind::Key,
            })
            .unwrap()
            .wait()
            .await
            .unwrap()
            .result
            .as_ref()
            .unwrap()
            .command
            .result
            .as_ref()
            .unwrap();
        let body = get(address, "/v3/debug/token-supply/height/2").await.2;
        let reward = ae_protocol::coinbase::mining_reward(&1.into())
            .add(&ae_protocol::coinbase::mining_reward(&2.into()));
        let expected: Value = serde_json::from_str(
            &num_bigint::BigUint::from_bytes_be(reward.as_bytes()).to_string(),
        )
        .unwrap();
        assert_eq!(body["pending_rewards"], expected);
        assert_eq!(body["accounts"], genesis()["accounts"]);
        assert_eq!(
            get(address, "/v3/debug/token-supply/height/0").await.2,
            genesis()
        );
        let before = db.view().unwrap().status();
        assert!(
            db.begin_gc(
                ae_chain::repository::retention::Selection::new(&[
                    ae_chain::repository::retention::Tree::Calls
                ])
                .unwrap()
            )
            .unwrap()
        );
        assert_eq!(get(address, "/v3/debug/token-supply/height/0").await.0, 410);
        let (code,headers,body)=request(address,"GET /v2/debug/token-supply/height/0 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: https://client.example\r\n\r\n").await;
        assert_eq!(code, 500);
        assert!(body.is_empty());
        assert!(!headers.contains_key("x-ae-height"));
        assert!(!headers.contains_key("access-control-allow-origin"));
        assert_eq!(get(address, "/v3/debug/token-supply/height/2").await.0, 200);
        assert_eq!(db.view().unwrap().status(), before);
        within(running.shutdown()).await.unwrap();
    }
}

#[tokio::test]
async fn token_supply_http_shares_update_capacity_cancels_disconnects_and_fences_gc_replacement() {
    for action in ["disconnect", "timeout", "gc"] {
        let lab = Lab::new();
        let p = internal::prepared(&lab, false, true);
        let db = p.configured().chain().database().clone();
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let mut config = listener();
        config.submissions.updates = 1;
        config.timeout = if action == "timeout" {
            Duration::from_millis(700)
        } else {
            Duration::from_secs(5)
        };
        let server = running.listen_http(config).await.unwrap();
        let address = server.status().address;
        let importer = h.importer().unwrap();
        let initial = importer.available();
        let before = db.view().unwrap().status();
        let (entered, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release, wait) = std::sync::mpsc::sync_channel(1);
        let blocker = importer
            .service_work(1)
            .unwrap()
            .submit(move || {
                entered.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(15)).unwrap();
            })
            .unwrap();
        within(async {
            while entered_rx.try_recv().is_err() {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        let occupied = importer.available();
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(b"GET /v3/debug/token-supply/height/0 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        within(async {
            while importer.available().0 == occupied.0 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        assert_eq!(
            get(address, "/v3/debug/crash").await.2,
            json!({"reason":"Temporary overload"})
        );
        if action == "disconnect" {
            drop(socket);
            within(async {
                loop {
                    let r = get(address, "/v3/debug/crash").await;
                    if r.0 == 503 {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        continue;
                    }
                    assert_eq!(r.0, 500);
                    break;
                }
            })
            .await;
        } else if action == "timeout" {
            let mut raw = vec![];
            within(socket.read_to_end(&mut raw)).await.unwrap();
            assert!(raw.starts_with(b"HTTP/1.1 500"));
        } else {
            let workers = h.pow().unwrap().workers().unwrap();
            let old = workers.bindings().gc.unwrap().current().unwrap();
            workers
                .restart(
                    ae_sync::runtime::workers::Child::GarbageCollection,
                    workers.status().gc_generation,
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            within(async {
                loop {
                    if let Some(new) = workers.bindings().gc.as_ref().and_then(|b| b.current())
                        && !old.same_worker(&new)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await;
            release.send(()).unwrap();
            within(blocker.wait()).await.unwrap();
            let mut raw = vec![];
            within(socket.read_to_end(&mut raw)).await.unwrap();
            assert!(raw.starts_with(b"HTTP/1.1 503"));
            // The replacement binding is published before the outer runtime
            // necessarily observes the worker family's restored readiness.
            ready(&mut h).await;
            within(async {
                while importer.available() != initial {
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await;
            assert_eq!(get(address, "/v3/debug/token-supply/height/0").await.0, 200);
            within(running.shutdown()).await.unwrap();
            continue;
        }
        release.send(()).unwrap();
        within(blocker.wait()).await.unwrap();
        within(async {
            while importer.available() != initial {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        assert_eq!(db.view().unwrap().status(), before);
        assert_eq!(get(address, "/v3/debug/token-supply/height/0").await.0, 200);
        within(running.shutdown()).await.unwrap();
    }
}

#[tokio::test]
async fn token_supply_http_enforces_ordinary_byte_limit_and_returns_credit_after_write() {
    for persist in [false, true] {
        let lab = Lab::new();
        let p = internal::prepared(&lab, persist, true);
        let db = p.configured().chain().database().clone();
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let before = db.view().unwrap().status();
        let mut config = listener();
        config.submissions.updates = 1;
        #[cfg(feature = "test-support")]
        let output = config.output_probe.clone();
        let server = running.listen_http(config).await.unwrap();
        let address = server.status().address;
        let importer = h.importer().unwrap();
        let (slots, bytes) = importer.available();
        // The HTTP renderer reserves an extra MiB beyond the chain traversal.
        let charge = ae_chain::supply::Limits::default()
            .retained_weight(db.read_config())
            .unwrap()
            + (1 << 20);
        assert!(slots > 2 && bytes > charge);
        let held = importer.service_work(bytes - charge).unwrap();
        for path in [
            "/v2/debug/token-supply/height/0",
            "/v3/debug/token-supply/height/0",
        ] {
            // There is no download. Ordinary byte pressure must not spill
            // over to the download reader, even with spare job slots.
            let one_byte = importer.service_work(1).unwrap();
            assert_eq!(importer.available(), (slots - 2, charge - 1));
            let (status, headers, body) = get(address, path).await;
            assert_eq!(
                (status, body),
                (503, json!({"reason":"Temporary overload"}))
            );
            assert_eq!(headers["retry-after"], "3");
            assert_eq!(importer.available(), (slots - 2, charge - 1));
            drop(one_byte);
            assert_eq!(importer.available(), (slots - 1, charge));

            #[cfg(feature = "test-support")]
            let mut writing = output.hold_next();
            let reply = tokio::spawn(async move { get(address, path).await });
            #[cfg(feature = "test-support")]
            {
                assert_eq!(within(writing.entered()).await.unwrap(), 200);
                assert_eq!(importer.available(), (slots - 2, 0));
                assert!(writing.release());
            }
            let (status, headers, body) = within(reply).await.unwrap();
            assert_eq!((status, body), (200, genesis()));
            assert_eq!(headers["x-ae-height"], "0");
            within(async {
                while importer.available() != (slots - 1, charge) {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }
        drop(held);
        assert_eq!(importer.available(), (slots, bytes));
        assert_eq!(db.view().unwrap().status(), before);
        within(running.shutdown()).await.unwrap();
    }
}
