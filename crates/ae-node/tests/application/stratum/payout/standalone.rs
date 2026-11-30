use super::*;

struct LogsOnFailure(PathBuf);
impl Drop for LogsOnFailure {
    fn drop(&mut self) {
        if !thread::panicking() {
            return;
        }
        for entry in std::fs::read_dir(&self.0).unwrap().flatten() {
            if entry.path().extension().is_some_and(|s| s == "log") {
                let Ok(text) = std::fs::read_to_string(entry.path()) else {
                    continue;
                };
                let tail = text.lines().rev().take(64).collect::<Vec<_>>();
                eprintln!(
                    "node log {:?}:\n{}",
                    entry.path(),
                    tail.into_iter().rev().collect::<Vec<_>>().join("\n")
                );
            }
        }
    }
}

fn get(address: SocketAddr, path: &str) -> (u16, Value) {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        let response = request(
            address,
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
        );
        if response == (503, json!({"reason":"Temporary overload"})) {
            assert!(
                Instant::now() < end,
                "{path} remained saturated: {response:?}"
            );
            thread::sleep(Duration::from_millis(5));
            continue;
        }
        return response;
    }
}

struct Feed {
    send: Option<tokio::sync::mpsc::Sender<(KeyHeader, mpsc::Sender<()>)>>,
    task: Option<thread::JoinHandle<()>>,
}
impl Feed {
    fn connect(ready: &Value, remote: PeerPublicKey) -> Self {
        use ae_p2p::{
            message::{Kind, Message, Value as Field},
            noise, ping, runtime as net,
        };
        let address: SocketAddr = ready["sync"].as_str().unwrap().parse().unwrap();
        let genesis = Hash256(bytes(&ready["genesis"]).try_into().unwrap());
        let network = ready["network_id"].as_str().unwrap().as_bytes().to_vec();
        let (send, mut receive) = tokio::sync::mpsc::channel::<(KeyHeader, mpsc::Sender<()>)>(1);
        let (started, ready) = mpsc::channel();
        let task = thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let socket = tokio::net::TcpStream::connect(address).await.unwrap();
                    let identity = noise::Identity::from_secret([81; 32]);
                    let network = noise::Network::new(1, genesis, &network).unwrap();
                    let (client, mut events, driver) = net::establish(
                        socket,
                        &identity,
                        &network,
                        noise::Role::Initiator(remote),
                        Default::default(),
                    )
                    .await
                    .unwrap();
                    let driver = tokio::spawn(driver.run());
                    let ping = ping::encode(
                        &ping::Local {
                            genesis,
                            best: genesis,
                            height: 0,
                            difficulty: 1u64.into(),
                            temporary: false,
                        },
                        vec![],
                        &[],
                        ping::Encoding {
                            version: 2,
                            minimum_version: 1,
                            port: 3015,
                            share: 0u64.into(),
                            limits: Default::default(),
                        },
                    )
                    .unwrap();
                    assert!(matches!(
                        client.request(&ping, None).unwrap().await.unwrap(),
                        net::Reply::Response(_)
                    ));
                    let replies = client.clone();
                    let drain = tokio::spawn(async move {
                        while let Some(event) = events.recv().await {
                            if let net::Event::Message(received) = event
                                && received.message().kind() == Kind::Ping
                            {
                                let packet = ping::encode(
                                    &ping::Local {
                                        genesis,
                                        best: genesis,
                                        height: 0,
                                        difficulty: 1u64.into(),
                                        temporary: false,
                                    },
                                    vec![],
                                    &[],
                                    ping::Encoding {
                                        version: received.message().version(),
                                        minimum_version: 1,
                                        port: 3015,
                                        share: 0u64.into(),
                                        limits: Default::default(),
                                    },
                                )
                                .unwrap();
                                let response =
                                    Message::response_ok(&packet, Default::default()).unwrap();
                                let Ok(ticket) = replies.send(&response) else {
                                    break;
                                };
                                if ticket.await.is_err() {
                                    break;
                                }
                            }
                        }
                    });
                    started.send(()).unwrap();
                    while let Some((key, reply)) = receive.recv().await {
                        let block = Message::new(
                            Kind::KeyBlock,
                            1,
                            [(
                                "key_block".into(),
                                Field::Binary(Header::Key(key).encode().unwrap()),
                            )]
                            .into(),
                            Default::default(),
                        )
                        .unwrap();
                        assert!(matches!(
                            client.send(&block).unwrap().await.unwrap(),
                            net::Reply::Sent
                        ));
                        reply.send(()).unwrap();
                    }
                    client.shutdown();
                    driver.await.unwrap();
                    drain.await.unwrap();
                });
        });
        ready.recv_timeout(Duration::from_secs(20)).unwrap();
        Self {
            send: Some(send),
            task: Some(task),
        }
    }
    fn send(&self, key: KeyHeader) {
        let (send, done) = mpsc::channel();
        self.send.as_ref().unwrap().try_send((key, send)).unwrap();
        done.recv_timeout(Duration::from_secs(20)).unwrap();
    }
}
impl Drop for Feed {
    fn drop(&mut self) {
        self.send.take();
        self.task.take().unwrap().join().unwrap();
    }
}

fn command(lab: &Lab, contract: ContractPublicKey) -> Command {
    let mut command = lab.command();
    command.args([
        "--stratum-contract",
        &api::encode(api::ApiType::ContractPubkey, &contract.0),
    ]);
    command
}

fn stop(process: &mut Process) {
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
    process.wait(true);
}

fn inspect(lab: &Lab, contract: ContractPublicKey) -> ae_storage::stratum::payouts::Info {
    let application::command::Command::Run(args) = application::command::Command::parse(
        command(lab, contract).get_args().map(ToOwned::to_owned),
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(args.stratum_contract, Some(contract));
    let prepared = args
        .prepare(
            &lab.0,
            &[("HOME".into(), lab.0.as_os_str().to_owned())].into(),
            std::path::Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap();
    let db = prepared.configured().chain().database();
    db.view().unwrap().verify_tip().unwrap();
    let stored = db.stratum(Default::default()).unwrap();
    let rounds = stored.rounds(Default::default()).unwrap().unwrap();
    assert_eq!(rounds.config.delay, 180);
    let payout = stored.payouts(Default::default()).unwrap().unwrap();
    assert_eq!(payout.config.contract, contract);
    assert_eq!(payout.config.delay, 180);
    payout
}

fn advance(ready: &Value, feed: &Feed) {
    let address = addresses(ready)[0];
    let (code, pending) = get(address, "/v3/key-blocks/pending");
    assert_eq!(code, 200, "pending header: {pending}");
    let mut key = header(&pending);
    let next = key.common.height;
    eprintln!("sending peer key {next}");
    if next < 4 {
        let (nonce, proof) = solve(
            ae_crypto::blake2b_256(&cuckoo::sealing_bytes(&key).unwrap()),
            key.target,
            Part::new(Kind::Extra, 0, 4).unwrap(),
        );
        key.nonce = nonce.value();
        key.seal = proof.map(|e| u32::try_from(e).unwrap());
    } else {
        assert_eq!(key.target, 1338);
        ae_consensus::on_demand::seal(&mut key);
    }
    feed.send(key.clone());
    let end = Instant::now() + Duration::from_secs(10);
    let mut sent = Instant::now();
    loop {
        let (code, current) = get(address, "/v3/key-blocks/current/height");
        assert_eq!(code, 200, "waiting for peer key {next}: {current}");
        let actual = current["height"].as_u64().unwrap();
        if actual == next {
            break;
        }
        assert!(
            actual < next && Instant::now() < end,
            "peer key {next} not admitted; actual {actual}, status {:?}",
            get(address, "/v3/status")
        );
        // Gossip has no admission acknowledgement and can be dropped while
        // the previous committed job still holds its bounded reservation.
        // Reannounce exactly the same sealed key, without changing its bytes.
        if sent.elapsed() >= Duration::from_millis(50) {
            feed.send(key.clone());
            sent = Instant::now();
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn account(address: SocketAddr, key: &str) -> (u16, Value) {
    get(address, &format!("/v3/accounts/{key}"))
}

#[test]
fn foreground_payout_uses_operator_contract_and_real_180_block_rewards_and_confirmation() {
    let lab = Lab::new("pow_cuckoo", true);
    let _logs = LogsOnFailure(lab.0.clone());
    let deployer = ae_crypto::Ed25519SecretKey::from_seed(&[9; 32]);
    let owner = api::encode(api::ApiType::AccountPubkey, &deployer.public_key().0);
    let pool = ae_crypto::Ed25519SecretKey::from_seed(&[7; 32]);
    let caller = api::encode(api::ApiType::AccountPubkey, &pool.public_key().0);
    // Only the deployer can initially pay fees. The pool's one token makes
    // its account exist; actual delayed chain rewards must fund its payout.
    lab.write("alloc.json", &json!({owner:serde_json::from_str::<Value>("1000000000000000000000000000").unwrap(),caller.clone():1}));
    std::fs::create_dir_all(lab.0.join("pool-keys")).unwrap();
    std::fs::write(lab.0.join("pool-keys/sign_key.pub"), pool.public_key().0).unwrap();
    std::fs::write(
        lab.0.join("pool-keys/sign_key"),
        [vec![7; 32], pool.public_key().0.to_vec()].concat(),
    )
    .unwrap();
    let mut cfg = lab.config();
    cfg["chain"]["hard_forks"] = json!({"1":0,"3":1});
    cfg["chain"]["consensus"]["4"] = json!({"type":"on_demand"});
    cfg["mining"]["cuckoo"]["edge_bits"] = json!(15);
    cfg["mining"]["autostart"] = json!(true);
    cfg["mining"]["micro_block_cycle"] = json!(100);
    lab.write("node.json", &cfg);
    let remote = peer_key(&lab);
    let (create, contract) = deploy(&deployer);
    let mut process = Process::spawn(&lab, lab.command(), "standalone-deploy");
    let ready = process.event("ready");
    let feed = Feed::connect(&ready, remote);
    advance(&ready, &feed);
    let address = addresses(&ready)[0];
    let body = json!({"tx":api::encode(api::ApiType::Transaction,&create.encode())}).to_string();
    let (code, response) = request(
        address,
        &format!(
            "POST /v3/transactions HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    assert_eq!(code, 200, "{response}");
    let create_path = format!(
        "/v3/transactions/{}",
        api::encode(api::ApiType::TxHash, create.hash().as_ref())
    );
    until(|| (read(address, &create_path)["block_height"] == 1).then_some(()));
    drop(feed);
    stop(&mut process);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    cfg["stratum"] = json!({"enabled":true,"connection":{"port":port,"max_connections":4,"num_acceptors":2},"session":{"edge_bits":15,"skip_num_blocks":0,"max_solve_time":120},"reward":{"keys":{"dir":"pool-keys"},"beneficiaries":[]}});
    lab.write("node.json", &cfg);
    let mut process = Process::spawn(&lab, command(&lab, contract), "standalone-rewards");
    let ready = process.event("ready");
    let feed = Feed::connect(&ready, remote);
    let address = addresses(&ready)[0];
    let socket = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut stream = BufReader::new(socket);
    let mut jobs = std::collections::VecDeque::new();
    send(
        &mut stream,
        1,
        "mining.subscribe",
        json!(["maturity-test/1", null, null, port]),
    );
    let subscribed = reply(&mut stream, 1, &mut jobs);
    assert!(subscribed["error"].is_null());
    let extra = Part::from_hex(Kind::Extra, subscribed["result"][1].as_str().unwrap(), 4).unwrap();
    let miner_account = api::encode(api::ApiType::AccountPubkey, &[77; 32]);
    send(
        &mut stream,
        2,
        "mining.authorize",
        json!([format!("{miner_account}.one"), null]),
    );
    assert_eq!(reply(&mut stream, 2, &mut jobs)["result"], true);
    advance(&ready, &feed);
    for attempt in 0..4 {
        let work = jobs.pop_front().unwrap_or_else(|| {
            loop {
                let v = packet(&mut stream);
                if v["method"] == "mining.notify" {
                    break v;
                }
            }
        });
        let hash = Hash256(
            hex::decode(work["params"][2].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let (nonce, proof) = solve(hash, 0x2100ffff, extra);
        send(
            &mut stream,
            3 + attempt,
            "mining.submit",
            json!([
                format!("{miner_account}.one"),
                work["params"][0],
                nonce.to_hex(),
                proof.to_vec()
            ]),
        );
        assert_eq!(reply(&mut stream, 3 + attempt, &mut jobs)["result"], true);
        if height(address) == 3 {
            break;
        }
    }
    at_height(address, 3);
    drop(stream);
    assert_eq!(account(address, &caller).1["balance"], 1);
    let absent = account(address, &miner_account);
    assert_eq!(absent.0, 404, "{absent:?}");
    for expected in 4..=182 {
        advance(&ready, &feed);
        assert_eq!(height(address), expected);
        if expected == 4 {
            let status = read(address, "/v3/status");
            assert_eq!(status["top_block_height"], 4);
            assert_eq!(status["difficulty"], 1338);
            assert_eq!(status["hashrate"], 0);
        }
    }
    let absent = account(address, &miner_account);
    assert_eq!(absent.0, 404, "{absent:?}");
    drop(feed);
    stop(&mut process);
    let before = inspect(&lab, contract);
    assert!(before.pending.is_none() && before.last.is_none());

    let mut process = Process::spawn(&lab, command(&lab, contract), "standalone-mature");
    let ready = process.event("ready");
    let feed = Feed::connect(&ready, remote);
    assert_eq!(ready["active_consensus"], "OnDemand");
    let address = addresses(&ready)[0];
    advance(&ready, &feed);
    at_height(address, 183);
    let paid = until(|| {
        let (code, value) = account(address, &miner_account);
        (code == 200).then_some(value)
    });
    drop(feed);
    stop(&mut process);
    let mature = inspect(&lab, contract);
    let record = mature.pending.unwrap();
    assert!(mature.last.is_none());
    assert_eq!(record.payment.id.0, 3);
    assert!(matches!(
        record.signed.as_ref().unwrap().dispatch,
        ae_storage::stratum::payouts::Dispatch::Done {
            outcome: ae_storage::stratum::payouts::Outcome::Accepted { .. },
            ..
        }
    ));
    let expected = record
        .request
        .as_ref()
        .unwrap()
        .prepared
        .absolute()
        .get(miner_account.as_bytes())
        .unwrap()
        .to_string();
    assert_eq!(paid["balance"].to_string(), expected);
    let hash = record.hash().unwrap().unwrap();
    let mut rejected = Process::spawn(
        &lab,
        command(&lab, ContractPublicKey([99; 32])),
        "standalone-wrong-contract",
    );
    rejected.wait(false);
    assert_eq!(
        std::fs::read_to_string(&rejected.log).unwrap().trim(),
        "node startup failed during runtime readiness"
    );
    assert_eq!(inspect(&lab, contract).pending, Some(record.clone()));
    let path = format!(
        "/v3/transactions/{}",
        api::encode(api::ApiType::TxHash, hash.as_ref())
    );
    let mut process = Process::spawn(&lab, command(&lab, contract), "standalone-confirming");
    let ready = process.event("ready");
    let feed = Feed::connect(&ready, remote);
    let address = addresses(&ready)[0];
    let included = read(address, &path);
    assert_eq!(included["block_height"], 183);
    assert_eq!(
        read(address, &format!("{path}/info"))["call_info"]["return_type"],
        "ok"
    );
    for expected in 184..=362 {
        advance(&ready, &feed);
        assert_eq!(height(address), expected);
    }
    drop(feed);
    stop(&mut process);
    let unconfirmed = inspect(&lab, contract);
    assert_eq!(unconfirmed.pending.as_ref().unwrap().signed, record.signed);
    assert!(
        unconfirmed.last.is_none(),
        "179 key blocks cannot confirm a 180-block payout"
    );
    let mut process = Process::spawn(&lab, command(&lab, contract), "standalone-confirmed");
    let ready = process.event("ready");
    let feed = Feed::connect(&ready, remote);
    let address = addresses(&ready)[0];
    advance(&ready, &feed);
    at_height(address, 363);
    // The public foreground service owns the native ten-second confirmation
    // timer. Wait through one interval before inspecting its durable result.
    thread::sleep(Duration::from_secs(11));
    assert_eq!(
        account(address, &miner_account).1["balance"].to_string(),
        expected
    );
    assert_eq!(read(address, &path), included);
    drop(feed);
    stop(&mut process);
    let done = inspect(&lab, contract);
    assert!(done.pending.is_none());
    let complete = done.last.unwrap();
    assert_eq!(complete.hash, hash);
    assert_eq!(complete.height, 183);
    assert!(complete.pruned);
    let reopened = inspect(&lab, contract);
    assert_eq!(reopened.last, Some(complete));
    assert!(reopened.pending.is_none());
}
