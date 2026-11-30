use super::*;

async fn query(path: &Path, timeout: Option<&str>) -> Response {
    let mut arguments = vec![
        OsString::from("--socket"),
        path.as_os_str().to_owned(),
        OsString::from("status"),
    ];
    if let Some(timeout) = timeout {
        arguments.extend(["-t", timeout].map(OsString::from));
    }
    within(execute(Arguments::parse(arguments).unwrap()))
        .await
        .unwrap()
}
async fn check(path: &Path, h: &node::Handle, pending: usize, stage: &str) {
    // Background chain work shares the bounded read service. Retry only this
    // read-only success assertion on its documented limit response; the
    // deliberately saturated case below still requires an immediate error.
    let response = within(async {
        loop {
            let response = query(path, None).await;
            if response.success {
                break response;
            }
            assert_eq!(
                response.text,
                "Status not available {error,limit}\n",
                "{stage}: family {:?}, mode {:?}, response {response:?}",
                h.status().family,
                h.mode()
            );
            eprintln!(
                "status capacity wait: {stage}, family {:?}, mode {:?}, importer available {:?}",
                h.status().family,
                h.mode(),
                h.importer().map(|i| i.available())
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let fields = socket::status_fields(&response.text);
    let key = h
        .importer()
        .unwrap()
        .top_key()
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        fields["Genesis block Hash"],
        api::encode(ApiType::KeyBlockHash, key.genesis.as_ref())
    );
    assert_eq!(
        fields["Top key block hash"],
        api::encode(ApiType::KeyBlockHash, key.selected.key.as_ref())
    );
    assert_eq!(fields["Top block height"], key.selected.height.to_string());
    assert_eq!(
        fields["Top block protocol"],
        if key.selected.height == 0 {
            "1 (roma)"
        } else {
            "6 (ceres)"
        }
    );
    let difficulty = if h.status().family == node::Family::OnDemand {
        "1338".into()
    } else {
        let d = ae_consensus::target::Target(key.header.target)
            .difficulty()
            .unwrap();
        num_bigint::BigUint::from_bytes_be(d.as_bytes()).to_string()
    };
    assert_eq!(fields["Difficulty"], difficulty);
    assert_eq!(fields["Pending transactions count"], pending.to_string());
    assert_eq!(fields["Network id"], "ae_configured_services");
    assert_eq!(fields["Node version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        fields["Node revision"],
        option_env!("AETERNITY_REVISION").unwrap_or("")
    );
    assert_eq!(fields["Syncing"], "false");
    assert_eq!(fields["Sync progress"], "100.0");
    let peer = h
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .keys
        .unwrap()
        .current()
        .unwrap()
        .peer_public_key()
        .unwrap()
        .await
        .unwrap();
    assert_eq!(
        fields["Peer pubkey"],
        api::encode(ApiType::PeerPubkey, peer.as_ref())
    );
    let interactive = within(async {
        loop {
            let response = cli(path, "show status", None).await;
            if response.success {
                break response;
            }
            assert_eq!(response.text, "Status not available {error,limit}\n");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let actual: std::collections::BTreeMap<_, _> = interactive
        .text
        .split("\r\n")
        .filter(|s| !s.is_empty())
        .map(|s| {
            let (key, value) = s.split_once(" : ").unwrap();
            (key.trim_end(), value)
        })
        .collect();
    assert_eq!(actual.len(), 14);
    assert!(!actual.contains_key("Top block protocol"));
    for (key, value) in actual {
        assert_eq!(value, fields[key], "interactive field {key}, stage {stage}");
    }
}

#[tokio::test]
async fn status_admin_tracks_micro_tops_protocol_pool_replacement_and_reader_pressure() {
    for kind in ["on_demand", "pow_cuckoo"] {
        for system in [
            json!({}),
            json!({"dev_mode":true}),
            json!({"maintenance_mode":true}),
        ] {
            let lab = Lab::new();
            let p = prepare(lab.services(kind, system, Default::default()));
            let tx = transfer(p.configured());
            let db = p.configured().chain().database().clone();
            let running = p
                .launch(
                    if kind == "on_demand" {
                        commands(&lab)
                    } else {
                        cuckoo(&lab)
                    },
                    || Ok(Default::default()),
                )
                .unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            if let Some(mut c) = h.connections() {
                let mut g = connection_ready(&mut c, 1).await;
                while !g.network.status().ready {
                    g.network.changed().await.unwrap();
                }
            }
            let directory = socket::Directory::new();
            let path = directory.path();
            let server = Listener::bind(&path).unwrap().start(h.clone());
            check(&path, &h, 0, "initial").await;
            let workers = h.pow().unwrap().workers().unwrap();
            let pool = workers.bindings().admission.current().unwrap().client;
            let before = pool.info().submitted;
            assert_eq!(
                query(&path, Some("0")).await.text,
                "Admin request timed out\n"
            );
            assert_eq!(before, pool.info().submitted);
            let revision = db.pool_view().unwrap().revision();
            check(&path, &h, 0, "readonly").await;
            assert_eq!(revision, db.pool_view().unwrap().revision());
            let importer = h.importer().unwrap();
            let mut held = vec![];
            loop {
                match importer.top_key() {
                    Ok(ticket) => held.push(ticket.wait_retained().await.unwrap()),
                    Err(ae_sync::chain::Error::Busy) => break,
                    _ => panic!(),
                }
                assert!(held.len() <= 64);
            }
            assert!(!held.is_empty());
            assert_eq!(
                query(&path, None).await.text,
                "Status not available {error,limit}\n"
            );
            assert_eq!(
                cli(&path, "show status", None).await.text,
                "Status not available {error,limit}\n"
            );
            drop(held);
            check(&path, &h, 0, "after reader capacity release").await;
            pool.push(tx.clone(), ae_mempool::pool::Event::Created, false)
                .unwrap()
                .await
                .unwrap();
            check(&path, &h, 1, "active pool").await;
            pool.candidate(1_000_000, BTreeSet::new(), Default::default())
                .unwrap()
                .await
                .unwrap();
            check(&path, &h, 1, "visited pool").await;
            let old_commands = h.commands().map(|c| c.number);
            let production = h.pow().unwrap().status().production_starts;
            workers
                .restart(
                    workers::Child::Admission,
                    workers.status().admission_generation,
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            after_admission_restart(&mut h, production).await;
            check(&path, &h, 1, "admission replacement").await;
            if kind == "on_demand" {
                within(async {
                    loop {
                        if h.status().ready
                            && h.commands().is_some_and(|c| Some(c.number) > old_commands)
                        {
                            break;
                        }
                        h.changed().await.unwrap();
                    }
                })
                .await;
                let completion = h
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
                assert!(completion.result.as_ref().unwrap().command.result.is_ok());
                let view = db.view().unwrap();
                assert!(matches!(
                    view.require_block(view.status().tip.unwrap()).unwrap(),
                    ae_chain::block::Block::Micro(_)
                ));
                drop(view);
                let pool = workers.bindings().admission.current().unwrap().client;
                within(async {
                    loop {
                        let p = pool.inspection().unwrap().await.unwrap();
                        if p.active + p.visited == 0 {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                check(&path, &h, 0, "microblock commit").await;
            }
            if let Some(mut c) = h.connections() {
                let old = c.current().unwrap();
                old.network.shutdown();
                let mut new = connection_ready(&mut c, old.number + 1).await;
                while !new.network.status().ready {
                    new.network.changed().await.unwrap();
                }
                ready(&mut h).await;
                check(
                    &path,
                    &h,
                    usize::from(kind != "on_demand"),
                    "network replacement",
                )
                .await;
            }
            // The listener can still answer an authenticated unavailable read
            // after the runtime's owners have joined; it never starts services.
            let exit = within(running.shutdown()).await.unwrap();
            assert!(exit.status().joined && exit.status().failure.is_none());
            assert_eq!(
                query(&path, None).await.text,
                "Status not available {error,unavailable}\n"
            );
            server.join().await.unwrap();
        }
    }
}
