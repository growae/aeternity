use super::*;
use ae_codec::headers::Header;
use ae_node::http::Target;
#[path = "../../../common/key_block_http.rs"]
mod wire;

#[tokio::test]
async fn key_block_http_receives_once_preserves_raw_errors_and_local_seal_identity_in_both_stores()
{
    for persist in [false, true] {
        let lab = Lab::new();
        let p = internal::prepared(&lab, persist, false);
        let db = p.configured().chain().database().clone();
        let genesis = db
            .view()
            .unwrap()
            .require_header(db.view().unwrap().identity().genesis)
            .unwrap();
        let Header::Key(genesis) = genesis else {
            panic!()
        };
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running
            .listen_http(Config {
                target: Target::Internal,
                groups: ["chain".into()].into(),
                ..config()
            })
            .await
            .unwrap();
        let address = server.status().address;
        let initial = db.view().unwrap().status();
        for version in ["v2", "v3"] {
            assert_eq!(
                wire::post(
                    address,
                    &format!("/{version}/key-blocks?int-as-string=bad&ignored=%zz"),
                    &wire::body(&genesis)
                )
                .await,
                (200, json!({}))
            );
        }
        assert_eq!(db.view().unwrap().status(), initial);
        let pending = h.pending_key().unwrap();
        let candidate = within(pending.get().unwrap()).await.unwrap();
        let header = candidate.result.as_ref().unwrap().as_ref().clone();
        drop(candidate);
        let valid = wire::body(&header);
        for (field, value, code, reason) in [
            ("height", json!("1"), 500, "Internal server error"),
            (
                "height",
                serde_json::from_str("18446744073709551617").unwrap(),
                400,
                "Block rejected",
            ),
            ("nonce", json!("1"), 500, "Internal server error"),
            ("time", json!("1"), 400, "Block rejected"),
            ("target", json!("1338"), 400, "Invalid block"),
            ("version", json!("6"), 400, "Block rejected"),
            (
                "state_hash",
                json!(api::encode(ApiType::BlockStateHash, &[99; 32])),
                400,
                "Block rejected",
            ),
            (
                "prev_hash",
                json!(api::encode(ApiType::KeyBlockHash, &[99; 32])),
                400,
                "Block rejected",
            ),
        ] {
            let mut input = valid.clone();
            input[field] = value;
            assert_eq!(
                wire::post(address, "/v3/key-blocks", &input).await,
                (code, json!({"reason":reason})),
                "{field}"
            );
            assert_eq!(db.view().unwrap().status(), initial);
        }
        let importer = h.importer().unwrap();
        let capacity = importer.available();
        let mut held = vec![];
        while let Ok(work) = importer.service_work(1) {
            held.push(work);
            assert!(held.len() < 1024);
        }
        assert_eq!(
            wire::post(address, "/v3/key-blocks", &valid).await,
            (503, json!({"reason":"Temporary overload"}))
        );
        assert_eq!(db.view().unwrap().status(), initial);
        drop(held);
        assert_eq!(importer.available(), capacity);
        assert_eq!(
            wire::post(address, "/v3/key-blocks", &valid).await,
            (200, json!({}))
        );
        let received = db.view().unwrap().status();
        assert_eq!(received.revision, initial.revision + 1);
        assert_eq!(received.tip, Some(Header::Key(header).hash().unwrap()));
        assert_eq!(
            wire::post(address, "/v2/key-blocks", &valid).await,
            (200, json!({}))
        );
        assert_eq!(db.view().unwrap().status(), received);
        // Native emit_kb deliberately submits an unsealed candidate via sync.
        // Exercise the distinct local sealer path, which retains [1338].
        let candidate = within(h.pending_key().unwrap().get().unwrap())
            .await
            .unwrap();
        let mut sealed = candidate.result.as_ref().unwrap().as_ref().clone();
        drop(candidate);
        ae_consensus::on_demand::seal(&mut sealed);
        within(
            importer
                .import_created_key(sealed.clone(), sealed.time + 1, received.tip)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
        let view = db.view().unwrap();
        let tip = view.status();
        let key = view.require_header(tip.tip.unwrap()).unwrap();
        let Header::Key(key) = key else { panic!() };
        assert_eq!(
            view.header_record(tip.tip.unwrap())
                .unwrap()
                .unwrap()
                .seal_present,
            Some(true)
        );
        drop(view);
        assert_eq!(
            wire::post(address, "/v3/key-blocks", &wire::body(&key)).await,
            (400, json!({"reason":"Block rejected"}))
        );
        assert_eq!(db.view().unwrap().status(), tip);
        let old = h.importer().unwrap();
        let command = h.commands().unwrap().number;
        let workers = h.pow().unwrap().workers().unwrap();
        workers
            .restart(workers::Child::Keys, workers.status().keys_generation)
            .unwrap()
            .wait()
            .await
            .unwrap();
        within(async {
            loop {
                assert!(h.status().running && h.status().failure.is_none());
                if h.status().ready && h.commands().is_some_and(|c| c.number > command) {
                    break;
                }
                h.changed().await.unwrap();
            }
        })
        .await;
        assert!(Arc::ptr_eq(&old, &h.importer().unwrap()));
        assert_eq!(
            wire::post(address, "/v3/key-blocks", &valid).await,
            (200, json!({}))
        );
        within(running.shutdown()).await.unwrap();
        assert!(old.key_block_rules(1).is_err());
    }
}

#[tokio::test]
async fn key_block_http_cuckoo_verifies_saved_proof_and_rejects_missing_parent_in_both_stores() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../ae-consensus/tests/fixtures/mainnet_context.json"
    ))
    .unwrap();
    let valid = fixture["keys"].as_array().unwrap().last().unwrap()["api"].clone();
    for persist in [false, true] {
        let lab = Lab::new();
        let p = internal::prepared_family(&lab, persist, false, "pow_cuckoo");
        let db = p.configured().chain().database().clone();
        let mut running = p.launch(cuckoo(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running
            .listen_http(Config {
                target: Target::Internal,
                groups: ["internal".into()].into(),
                ..config()
            })
            .await
            .unwrap();
        let initial = db.view().unwrap().status();
        let parsed = ae_node::http::key_block::Request::parse(
            ae_node::http::key_block::Body::Complete(valid.to_string().as_bytes()),
            true,
            "",
            Default::default(),
        )
        .unwrap();
        let importer = h.importer().unwrap();
        let height = valid["height"].as_u64().unwrap();
        let (mode, algorithm) = importer.key_block_consensus(u128::from(height)).unwrap();
        let rules = importer.key_block_rules(u128::from(height)).unwrap();
        parsed
            .decode(mode, algorithm)
            .unwrap()
            .validate_before_conductor(&ae_node::http::key_block::Prevalidation {
                protocol: rules.protocol,
                algorithm,
                edge_bits: rules.edge_bits,
                checkpoints: &rules.checkpoints,
                now_ms: 1_796_150_000_000,
            })
            .unwrap();
        assert_eq!(
            wire::post(
                server.status().address,
                "/v3/key-blocks?int-as-string=bad",
                &valid
            )
            .await,
            (400, json!({"reason":"Block rejected"}))
        );
        let mut absent = valid.clone();
        absent["pow"] = json!(vec![0; 42]);
        assert_eq!(
            wire::post(server.status().address, "/v3/key-blocks", &absent).await,
            (500, json!({"reason":"Internal server error"}))
        );
        assert_eq!(db.view().unwrap().status(), initial);
        within(running.shutdown()).await.unwrap();
    }
}

#[tokio::test]
async fn key_block_http_update_queue_timeout_and_disconnect_cancel_accepted_intake() {
    for disconnect in [false, true] {
        let lab = Lab::new();
        let p = internal::prepared(&lab, false, false);
        let db = p.configured().chain().database().clone();
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let mut config = Config {
            target: Target::Internal,
            groups: ["chain".into()].into(),
            timeout: Duration::from_millis(700),
            ..config()
        };
        config.submissions.updates = 1;
        let server = running.listen_http(config).await.unwrap();
        let address = server.status().address;
        let candidate = within(h.pending_key().unwrap().get().unwrap())
            .await
            .unwrap();
        let header = candidate.result.as_ref().unwrap().as_ref().clone();
        drop(candidate);
        let valid = wire::body(&header);
        let hash = Header::Key(header).hash().unwrap();
        let before = db.view().unwrap().status();
        let importer = h.importer().unwrap();
        let initial_capacity = importer.available();
        let (entered, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release, wait) = std::sync::mpsc::sync_channel(1);
        // Occupy the actual importer's sole read worker, leaving intake quota
        // available. The HTTP submission can be accepted but cannot validate
        // or reach the producer's write lane until this controlled work ends.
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
        let occupied_capacity = importer.available();
        let mut socket = TcpStream::connect(address).await.unwrap();
        let raw = valid.to_string();
        socket.write_all(format!("POST /v3/key-blocks HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{raw}",raw.len()).as_bytes()).await.unwrap();
        within(async {
            while importer.available().0 == occupied_capacity.0 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        // A decoding failure cannot consume import quota. This distinguishes
        // the shared update queue from the already accepted import's quota.
        let mut queued = valid.clone();
        queued["target"] = json!("bad");
        assert_eq!(
            wire::post(address, "/v3/key-blocks", &queued).await,
            (503, json!({"reason":"Temporary overload"}))
        );
        if disconnect {
            drop(socket);
            // Observe the released update permit before unblocking intake;
            // this proves the socket monitor has canceled the first receipt.
            let mut probe = valid.clone();
            probe["target"] = json!("bad");
            within(async {
                loop {
                    let reply = wire::post(address, "/v3/key-blocks", &probe).await;
                    if reply == (503, json!({"reason":"Temporary overload"})) {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        continue;
                    }
                    assert_eq!(reply, (400, json!({"reason":"Invalid block"})));
                    break;
                }
            })
            .await;
        } else {
            let mut response = vec![];
            within(socket.read_to_end(&mut response)).await.unwrap();
            assert!(response.starts_with(b"HTTP/1.1 503"));
            drop(socket);
        }
        assert_eq!(db.view().unwrap().status(), before);
        release.send(()).unwrap();
        within(blocker.wait()).await.unwrap();
        within(async {
            while importer.available() != initial_capacity {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        assert!(db.view().unwrap().block(hash).unwrap().is_none());
        assert_eq!(db.view().unwrap().status(), before);
        within(running.shutdown()).await.unwrap();
    }
}
