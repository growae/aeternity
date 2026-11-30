use super::*;

#[test]
fn foreground_mixed_stratum_settles_the_activation_solution_and_accepts_on_demand_peer_blocks() {
    let lab = Lab::new("pow_cuckoo", true);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let mut config = lab.config();
    config["chain"]["consensus"]["3"] = json!({"type":"on_demand"});
    config["mining"]["cuckoo"]["edge_bits"] = json!(15);
    config["mining"]["autostart"] = json!(true);
    config["stratum"] = json!({"enabled":true,"connection":{"port":port,"max_connections":4,"num_acceptors":2},"session":{"edge_bits":15,"skip_num_blocks":0,"max_solve_time":120},"reward":{"keys":{"dir":"pool-keys"},"beneficiaries":[]}});
    lab.write("node.json", &config);
    let keys = ae_sync::keys::Worker::spawn(ae_sync::keys::Config::new(
        lab.0.join("keys"),
        b"local-test".to_vec(),
    ))
    .unwrap();
    let remote = keys.info().keys.peer;
    keys.shutdown().unwrap();
    let mut process = Process::spawn(&lab, lab.command(), "mixed-stratum-solved");
    let ready = process.event("ready");
    assert_eq!(ready["active_consensus"], "Cuckoo");
    let address = addresses(&ready)[0];
    let transport: SocketAddr = ready["stratum"].as_str().unwrap().parse().unwrap();
    let socket = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, transport.port())).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let mut stream = BufReader::new(socket);
    let mut jobs = std::collections::VecDeque::new();
    send(
        &mut stream,
        1,
        "mining.subscribe",
        json!(["mixed-test/1", null, null, port]),
    );
    let subscribed = packet(&mut stream);
    assert_eq!(subscribed["id"], 1);
    assert!(subscribed["error"].is_null());
    let extra = Part::from_hex(Kind::Extra, subscribed["result"][1].as_str().unwrap(), 4).unwrap();
    let account = api::encode(api::ApiType::AccountPubkey, &[77; 32]);
    send(
        &mut stream,
        2,
        "mining.authorize",
        json!([format!("{account}.one"), null]),
    );
    assert_eq!(reply(&mut stream, 2, &mut jobs)["result"], true);
    let initial = jobs.pop_front().unwrap_or_else(|| {
        loop {
            let p = packet(&mut stream);
            if p["method"] == "mining.notify" {
                break p;
            }
        }
    });
    let mut first = header(&read(address, "/v3/key-blocks/pending"));
    let (miner, proof) = solve(
        ae_crypto::blake2b_256(&cuckoo::sealing_bytes(&first).unwrap()),
        first.target,
        Part::new(Kind::Extra, 0, 4).unwrap(),
    );
    first.nonce = miner.value();
    first.seal = proof.map(|n| u32::try_from(n).unwrap());
    let peer = Peer::gossip(&ready, remote, first);
    at_height(address, 1);
    let work = loop {
        let work = jobs.pop_front().unwrap_or_else(|| packet(&mut stream));
        if work["method"] == "mining.notify" && work["params"][0] != initial["params"][0] {
            break work;
        }
    };
    let hash = Hash256(
        hex::decode(work["params"][2].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    );
    let (miner, proof) = solve(hash, 0x2100ffff, extra);
    let params = json!([
        format!("{account}.one"),
        work["params"][0],
        miner.to_hex(),
        proof.to_vec()
    ]);
    send(&mut stream, 3, "mining.submit", params.clone());
    assert_eq!(reply(&mut stream, 3, &mut jobs)["result"], true);
    at_height(address, 2);
    let accepted = read(address, "/v3/key-blocks/current");
    let sealed = header(&accepted);
    assert!(
        cuckoo::verify_key_seal_with_edge_bits(&sealed, cuckoo::EdgeBits::new(15).unwrap())
            .unwrap()
    );
    let mut next = header(&read(address, "/v3/key-blocks/pending"));
    assert_eq!(next.common.height, 3);
    assert_eq!(next.target, 1338);
    ae_consensus::on_demand::seal(&mut next);
    let expected_tip = Header::Key(next.clone()).hash().unwrap();
    let next_peer = Peer::gossip_as(&ready, remote, next, [82; 32]);
    at_height(address, 3);
    send(&mut stream, 4, "mining.submit", params);
    let late = reply(&mut stream, 4, &mut jobs);
    assert_ne!(
        late["result"], true,
        "late duplicate must not become another accepted solution"
    );
    assert!(
        jobs.is_empty(),
        "on-demand candidates must not become Cuckoo notifications: {jobs:?}"
    );
    assert_eq!(height(address), 3);
    drop((peer, next_peer));
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
    process.wait(true);
    let mut text = String::new();
    assert_eq!(stream.read_line(&mut text).unwrap(), 0);
    let mut process = Process::spawn(&lab, lab.command(), "mixed-stratum-solved-reopen");
    let ready = process.event("ready");
    assert_eq!(ready["active_consensus"], "OnDemand");
    at_height(addresses(&ready)[0], 3);
    assert_eq!(
        read(addresses(&ready)[0], "/v3/key-blocks/current")["hash"],
        api::encode(api::ApiType::KeyBlockHash, expected_tip.as_ref())
    );
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
    process.wait(true);
    let ae_node::application::command::Command::Run(args) =
        ae_node::application::command::Command::parse(
            lab.command().get_args().map(ToOwned::to_owned),
        )
        .unwrap()
    else {
        panic!()
    };
    let prepared = args
        .prepare(
            &lab.0,
            &[("HOME".into(), lab.0.as_os_str().to_owned())].into(),
            std::path::Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap();
    let state = prepared
        .configured()
        .chain()
        .database()
        .stratum(Default::default())
        .unwrap();
    let journal = state.mining(Default::default()).unwrap();
    let expected = Header::Key(sealed).hash().unwrap();
    let records = journal
        .page(ae_storage::stratum::mining::Phase::Done, None, 8)
        .unwrap()
        .0;
    let accepted: Vec<_> = records
        .iter()
        .filter(|r| r.solution().unwrap().is_some_and(|s| s.hash() == expected))
        .collect();
    assert_eq!(accepted.len(), 1);
    let record = accepted[0];
    assert_eq!(record.attempts, 1);
    assert_eq!(record.receipt.input.account, account);
    assert!(record.accounted_key.is_some());
    assert!(matches!(
        record.state,
        ae_storage::stratum::mining::State::Done(ae_storage::stratum::mining::Outcome::Accepted(_))
    ));
    assert_eq!(
        prepared
            .configured()
            .chain()
            .database()
            .view()
            .unwrap()
            .status()
            .tip,
        Some(expected_tip)
    );
    prepared
        .configured()
        .chain()
        .database()
        .view()
        .unwrap()
        .verify_tip()
        .unwrap();
}
