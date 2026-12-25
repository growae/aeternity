use super::*;
use ae_node::http::Config;
use md5::{Digest, Md5};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

fn prepared(lab: &Lab, enabled: bool, jobs: usize) -> node::Prepared {
    let configuration = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "http":{"cache":{"enabled":enabled}},
    }))
    .unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &configuration.resolve(&context).unwrap(),
        None,
        &lab.0,
        &empty(),
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000u64.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    let mut preparation = node::Preparation::default();
    preparation.pow.importer.jobs = jobs;
    node::Prepared::new(open, preparation).unwrap()
}
fn config() -> Config {
    Config {
        listen: ([127, 0, 0, 1], 0).into(),
        timeout: Duration::from_secs(5),
        ..Default::default()
    }
}
type Reply = (u16, BTreeMap<String, String>, Vec<u8>);
fn parse(bytes: &[u8]) -> (Reply, usize) {
    let mut fields = [httparse::EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut fields);
    let start = response.parse(bytes).unwrap().unwrap();
    let status = response.code.unwrap();
    let headers: BTreeMap<String, String> = response
        .headers
        .iter()
        .map(|h| (h.name.into(), std::str::from_utf8(h.value).unwrap().into()))
        .collect();
    let size = if status == 304 {
        assert!(!headers.contains_key("content-length"));
        0
    } else {
        headers["content-length"].parse::<usize>().unwrap()
    };
    let end = start + size;
    ((status, headers, bytes[start..end].to_vec()), end)
}
fn clock() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}
fn date_seconds(value: &str) -> i64 {
    let p: Vec<_> = value.split_whitespace().collect();
    assert_eq!(p.len(), 6);
    assert_eq!(p[5], "GMT");
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|m| *m == p[2])
    .unwrap() as u8
        + 1;
    let date = time::Date::from_calendar_date(
        p[3].parse().unwrap(),
        time::Month::try_from(month).unwrap(),
        p[1].parse().unwrap(),
    )
    .unwrap();
    let t: Vec<u8> = p[4].split(':').map(|v| v.parse().unwrap()).collect();
    date.with_hms(t[0], t[1], t[2])
        .unwrap()
        .assume_utc()
        .unix_timestamp()
}
async fn exchange(address: SocketAddr, method: &str, path: &str, extra: &str, body: &str) -> Reply {
    within(async {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let raw = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{extra}\r\n{body}"
        );
        socket.write_all(raw.as_bytes()).await.unwrap();
        let mut bytes = vec![];
        socket.read_to_end(&mut bytes).await.unwrap();
        let (reply, end) = parse(&bytes);
        assert_eq!(end, bytes.len());
        reply
    })
    .await
}
async fn request(address: SocketAddr, method: &str, path: &str, extra: &str, body: &str) -> Reply {
    let before = clock();
    let reply = exchange(address, method, path, extra, body).await;
    let after = clock();
    assert_eq!(reply.1["server"], "aeternity");
    assert!((before..=after).contains(&date_seconds(&reply.1["date"])));
    reply
}
async fn get(address: SocketAddr, path: &str, extra: &str) -> Reply {
    request(address, "GET", path, extra, "").await
}
async fn produce(h: &node::Handle, command: Command) {
    while h.try_output().is_some() {}
    let receipt = h
        .commands()
        .unwrap()
        .client
        .submit(command)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        receipt.result.as_ref().unwrap().command.result.is_ok(),
        "{receipt:?}"
    );
    drop(receipt);
    while h.try_output().is_some() {}
}

#[tokio::test]
async fn cache_headers_follow_real_key_micro_transaction_and_reorg_state() {
    let lab = Lab::new();
    let prepared = prepared(&lab, true, 8);
    let db = prepared.configured().chain().database().clone();
    let tx = transfer(prepared.configured());
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let mut cfg = config();
    cfg.groups.insert("transaction".into());
    let http = running.listen_http(cfg).await.unwrap();
    let address = http.status().address;
    let original = get(address, "/v3/key-blocks/current", "").await;
    assert_eq!(original.0, 200);
    assert!(original.1.contains_key("etag"));
    assert!(original.1.contains_key("expires"));
    // Source-derived signed-height callback guards precede v2 schema checks.
    for path in ["/v2/key-blocks/height/-1", "/v2/generations/height/-1"] {
        for condition in ["", "If-None-Match: \"ordinary-other-validator\"\r\n"] {
            // Callback failures use the empty stream response, without
            // application headers. Ordinary schema errors still use request().
            let (status, headers, body) = exchange(address, "GET", path, condition, "").await;
            assert_eq!(status, 500, "{path}");
            assert!(body.is_empty());
            assert_eq!(
                headers,
                BTreeMap::from([
                    ("connection".into(), "close".into()),
                    ("content-length".into(), "0".into()),
                ]),
                "{path}"
            );
        }
    }
    assert!(
        !get(address, "/v3/headers/top", "")
            .await
            .1
            .contains_key("etag")
    );
    assert!(
        !get(address, "/v3/generations/current", "")
            .await
            .1
            .contains_key("etag")
    );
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
    let path = format!(
        "/v3/transactions/{}",
        api::encode(ApiType::TxHash, tx.hash().as_ref())
    );
    assert_eq!(get(address, &path, "").await.0, 404);
    pool.push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    let pending = get(address, &path, "").await;
    assert_eq!(pending.0, 200);
    assert_eq!(
        pending.1["etag"],
        format!("\"{}\"", hex::encode_upper(tx.hash().0))
    );
    assert!(!pending.1.contains_key("expires"));
    produce(
        &h,
        Command::Blocks {
            count: 2,
            kind: Kind::Any,
        },
    )
    .await;
    let mined = get(address, &path, "").await;
    assert_eq!(mined.0, 200);
    assert!(mined.1.contains_key("expires"));
    let block = db.view().unwrap().location(tx.hash()).unwrap().unwrap();
    let mut md5 = Md5::new();
    md5.update(tx.hash().0);
    md5.update(block.0);
    assert_eq!(
        mined.1["etag"],
        format!("\"{}\"", hex::encode_upper(md5.finalize()))
    );
    assert_ne!(mined.1["etag"], pending.1["etag"]);
    let generation = get(address, "/v3/generations/height/1", "").await;
    assert_eq!(generation.0, 200);
    assert_eq!(
        generation.1["etag"],
        format!("\"{}\"", hex::encode_upper(block.0))
    );
    let conditional = get(
        address,
        &path,
        &format!("If-None-Match: W/{}\r\n", mined.1["etag"]),
    )
    .await;
    assert_eq!(conditional.0, 304);
    assert!(conditional.2.is_empty());
    db.rollback(
        ae_chain::repository::rollback::Target::Height(0),
        Default::default(),
    )
    .unwrap();
    let missing = get(address, &path, "").await;
    assert_eq!(missing.0, 404);
    assert!(!missing.1.contains_key("etag"));
    assert!(!missing.1.contains_key("expires"));
    let conditional = get(
        address,
        &path,
        &format!("If-None-Match: {}\r\n", mined.1["etag"]),
    )
    .await;
    assert_eq!(conditional.0, 412);
    assert!(!conditional.1.contains_key("content-type"));
    assert_eq!(
        get(address, "/v3/key-blocks/current", "").await.1["etag"],
        original.1["etag"]
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(http.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn conditional_success_and_body_queries_share_one_read_slot() {
    let lab = Lab::new();
    let prepared = prepared(&lab, true, 1);
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let cfg = config();
    let probe = cfg.output_probe.clone();
    let http = running.listen_http(cfg).await.unwrap();
    let address = http.status().address;
    let importer = h.importer().unwrap();
    let available = importer.available();
    let first = get(address, "/v3/key-blocks/current", "").await;
    assert_eq!(
        first.0, 200,
        "metadata must drop its only credit before body query"
    );
    within(async {
        while importer.available() != available {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let mut hold = probe.hold_next();
    let extra = format!("If-None-Match: {}\r\n", first.1["etag"]);
    let client = tokio::spawn(async move { get(address, "/v3/key-blocks/current", &extra).await });
    assert_eq!(within(hold.entered()).await.unwrap(), 304);
    assert!(
        matches!(importer.current(), Err(ae_sync::chain::Error::Busy)),
        "terminal response retains real query credit"
    );
    assert!(hold.release());
    assert_eq!(within(client).await.unwrap().0, 304);
    within(async {
        while importer.available() != available {
            tokio::task::yield_now().await;
        }
    })
    .await;
    // Closing the actual listener cancels the held output; its read credit and
    // joined worker remain owned until the normal runtime shutdown completes.
    let mut hold = probe.hold_next();
    let extra = format!("If-None-Match: {}\r\n", first.1["etag"]);
    let writer = tokio::spawn(async move {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{extra}\r\n").as_bytes()).await.unwrap();
        let mut bytes = vec![];
        let _ = socket.read_to_end(&mut bytes).await;
        bytes
    });
    assert_eq!(within(hold.entered()).await.unwrap(), 304);
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined);
    within(hold.cancelled()).await;
    let _ = within(writer).await.unwrap();
    assert!(http.status().joined);
}

#[tokio::test]
async fn conditional_posts_short_circuit_before_real_write_admission() {
    let lab = Lab::new();
    let prepared = prepared(&lab, false, 1);
    let tx = transfer(prepared.configured());
    let db = prepared.configured().chain().database().clone();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let mut cfg = config();
    cfg.groups.insert("transaction".into());
    let listeners = running
        .listen_http_group(
            vec![
                cfg,
                Config {
                    target: ae_node::http::Target::Internal,
                    groups: ["internal".into()].into(),
                    ..config()
                },
                Config {
                    target: ae_node::http::Target::Rosetta,
                    groups: ["Network".into()].into(),
                    ..config()
                },
            ],
            None,
        )
        .await
        .unwrap();
    assert_eq!(listeners.len(), 3);
    let http = &listeners[0];
    let internal = &listeners[1];
    let rosetta = &listeners[2];
    let address = http.status().address;
    let body = json!({"tx":api::encode(ApiType::Transaction,&tx.encode())}).to_string();
    for condition in ["*", "\"ordinary-other-validator\""] {
        let result=request(address,"POST","/v3/transactions",&format!("Content-Type: application/json\r\nContent-Length: {}\r\nIf-None-Match: {condition}\r\n",body.len()),&body).await;
        assert_eq!(result.0, 412);
        assert!(result.2.is_empty());
        assert!(!result.1.contains_key("content-type"));
        assert!(!result.1.contains_key("etag"));
        assert!(
            ae_storage::pool::Stored::load(db.view().unwrap())
                .unwrap()
                .find_transaction(tx.hash())
                .unwrap()
                .is_none()
        );
    }
    let result = request(
        address,
        "POST",
        "/v3/transactions",
        &format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        ),
        &body,
    )
    .await;
    assert_eq!(result.0, 200);
    assert!(
        ae_storage::pool::Stored::load(db.view().unwrap())
            .unwrap()
            .find_transaction(tx.hash())
            .unwrap()
            .is_some()
    );
    let path = format!(
        "/v3/node/operator/mempool/hash/{}",
        api::encode(ApiType::TxHash, tx.hash().as_ref())
    );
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
    let before = pool.info().submitted;
    let deleted = request(
        internal.status().address,
        "DELETE",
        &path,
        "If-None-Match: *\r\n",
        "",
    )
    .await;
    assert_eq!(deleted.0, 412);
    assert_eq!(pool.info().submitted, before);
    assert_eq!(
        get(
            address,
            &format!(
                "/v3/transactions/{}",
                api::encode(ApiType::TxHash, tx.hash().as_ref())
            ),
            ""
        )
        .await
        .0,
        200
    );
    assert_eq!(
        request(internal.status().address, "DELETE", &path, "", "")
            .await
            .0,
        200
    );
    // Rosetta uses the same original REST handler/precondition ordering, even
    // though its network-list operation has no cache callback mapping.
    for condition in ["*", "\"ordinary-other-validator\""] {
        let result=request(rosetta.status().address,"POST","/network/list",&format!("Content-Type: application/json\r\nContent-Length: 2\r\nIf-None-Match: {condition}\r\n"),"{}").await;
        assert_eq!(result.0, 412);
        assert!(result.2.is_empty());
        assert!(!result.1.contains_key("content-type"));
    }
    assert_eq!(
        request(
            rosetta.status().address,
            "POST",
            "/network/list",
            "Content-Type: application/json\r\nContent-Length: 2\r\n",
            "{}"
        )
        .await
        .0,
        200
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn conditional_wire_headers_and_keep_alive_preserve_empty_response_framing() {
    let lab = Lab::new();
    let mut running = prepared(&lab, false, 1)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let http = running.listen_http(config()).await.unwrap();
    let address = http.status().address;
    assert_eq!(
        get(address, "/v2/key-blocks/height/-1", "").await.0,
        400,
        "disabled cache retains ordinary v2 schema validation"
    );
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(b"GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: *\r\n\r\nGET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
    let mut bytes = vec![];
    within(socket.read_to_end(&mut bytes)).await.unwrap();
    let (first, end) = parse(&bytes);
    assert_eq!(first.0, 304);
    assert!(!first.1.contains_key("content-type"));
    assert!(!first.1.contains_key("etag"));
    assert!(first.1.contains_key("date"));
    let (second, last) = parse(&bytes[end..]);
    assert_eq!(second.0, 200);
    assert_eq!(end + last, bytes.len());
    assert_eq!(
        serde_json::from_slice::<Value>(&second.2).unwrap()["height"],
        0
    );
    for (method, extra, status) in [
        ("OPTIONS", "", 200),
        ("POST", "", 405),
        ("GET", "Accept: text/plain\r\n", 406),
    ] {
        assert_eq!(
            request(address, method, "/v3/key-blocks/current", extra, "")
                .await
                .0,
            status
        );
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cache_validators_follow_the_body_when_a_key_arrives_after_metadata() {
    let lab = Lab::new();
    let mut running = prepared(&lab, true, 8)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let cfg = config();
    let probe = cfg.read_probe.clone();
    let http = running.listen_http(cfg).await.unwrap();
    let address = http.status().address;
    for version in ["v2", "v3"] {
        let path = format!("/{version}/key-blocks/current");
        let original = get(address, &path, "").await;
        assert_eq!(original.0, 200);

        // The real read queue gate runs after REST metadata and before
        // the body query. Change the selected key between these two reads.
        let mut gate = probe.hold_next();
        let target = path.clone();
        let client = tokio::spawn(async move { get(address, &target, "").await });
        within(gate.entered()).await.unwrap();
        produce(
            &h,
            Command::Blocks {
                count: 1,
                kind: Kind::Key,
            },
        )
        .await;
        assert!(gate.release());
        let changed = within(client).await.unwrap();
        let current = get(address, &path, "").await;
        assert_eq!((changed.0, current.0), (200, 200));
        assert_ne!(current.1["etag"], original.1["etag"]);
        assert_eq!(changed.2, current.2);
        assert_eq!(changed.1["etag"], current.1["etag"]);
        assert!(!changed.1.contains_key("expires"));
        assert!(current.1.contains_key("expires"));

        // A strong condition on the prior key no longer selects this body.
        let mut gate = probe.hold_next();
        let condition = format!("If-Match: {}\r\n", current.1["etag"]);
        let client = tokio::spawn(async move { get(address, &path, &condition).await });
        within(gate.entered()).await.unwrap();
        produce(
            &h,
            Command::Blocks {
                count: 1,
                kind: Kind::Key,
            },
        )
        .await;
        assert!(gate.release());
        let failed = within(client).await.unwrap();
        assert_eq!(failed.0, 412);
        assert!(failed.2.is_empty());
        assert!(!failed.1.contains_key("etag"));
        assert!(!failed.1.contains_key("expires"));

        // The same change does not invalidate a stable historical height.
        let historical = format!("/{version}/key-blocks/height/1");
        let first = get(address, &historical, "").await;
        assert_eq!(first.0, 200);
        let mut gate = probe.hold_next();
        let condition = format!("If-Match: {}\r\n", first.1["etag"]);
        let client = tokio::spawn(async move { get(address, &historical, &condition).await });
        within(gate.entered()).await.unwrap();
        produce(
            &h,
            Command::Blocks {
                count: 1,
                kind: Kind::Key,
            },
        )
        .await;
        assert!(gate.release());
        let stable = within(client).await.unwrap();
        assert_eq!(stable.0, 200);
        assert_eq!(stable.1["etag"], first.1["etag"]);
        assert!(stable.1.contains_key("expires"));
        assert_eq!(stable.2, first.2);
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(http.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cache_validators_follow_a_transaction_mined_after_metadata() {
    let lab = Lab::new();
    let prepared = prepared(&lab, true, 8);
    let tx = transfer(prepared.configured());
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let mut cfg = config();
    cfg.groups.insert("transaction".into());
    let probe = cfg.read_probe.clone();
    let http = running.listen_http(cfg).await.unwrap();
    let address = http.status().address;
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
    let path = format!(
        "/v3/transactions/{}",
        api::encode(ApiType::TxHash, tx.hash().as_ref())
    );
    pool.push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    let pending = get(address, &path, "").await;
    assert_eq!(pending.0, 200);
    let mut gate = probe.hold_next();
    let target = path.clone();
    let client = tokio::spawn(async move { get(address, &target, "").await });
    within(gate.entered()).await.unwrap();
    produce(
        &h,
        Command::Blocks {
            count: 2,
            kind: Kind::Any,
        },
    )
    .await;
    assert!(gate.release());
    let changed = within(client).await.unwrap();
    let mined = get(address, &path, "").await;
    assert_eq!((changed.0, mined.0), (200, 200));
    assert_ne!(mined.1["etag"], pending.1["etag"]);
    assert_eq!(changed.2, mined.2);
    assert_eq!(changed.1["etag"], mined.1["etag"]);
    let conditional = format!("If-None-Match: {}\r\n", changed.1["etag"]);
    assert_eq!(get(address, &path, &conditional).await.0, 304);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(http.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn block_bodies_retain_reader_credits_through_output_and_shutdown() {
    let lab = Lab::new();
    let prepared = prepared(&lab, true, 8);
    let db = prepared.configured().chain().database().clone();
    let tx = transfer(prepared.configured());
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let cfg = config();
    let output = cfg.output_probe.clone();
    let reads = cfg.read_probe.clone();
    let http = running.listen_http(cfg).await.unwrap();
    let address = http.status().address;
    let importer = h.importer().unwrap();
    let initial = importer.available();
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
    pool.push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    produce(
        &h,
        Command::Blocks {
            count: 2,
            kind: Kind::Any,
        },
    )
    .await;
    let before = db.view().unwrap().status();
    let micro = db.view().unwrap().location(tx.hash()).unwrap().unwrap();
    let encoded = api::encode(ApiType::MicroBlockHash, micro.as_ref());
    within(async {
        while importer.available() != initial {
            tokio::task::yield_now().await;
        }
    })
    .await;

    // Leave one slot for metadata followed by the body. Read the two
    // reservation sizes from the real importer without submitting work.
    let other: Vec<_> = (1..initial.0)
        .map(|_| importer.service_work(1).unwrap())
        .collect();
    let available = importer.available();
    assert_eq!(available.0, 1);
    let header = {
        let _permit = importer.block_header_query().unwrap();
        importer.available()
    };
    let block = {
        let _permit = importer.block_query().unwrap();
        importer.available()
    };
    assert!(header.1 < available.1 && block.1 < available.1);

    for (path, charge, status, field, expected) in [
        (
            "/v2/generations/height/1".to_owned(),
            block,
            200,
            "micro_blocks",
            json!([encoded]),
        ),
        (
            "/v3/key-blocks/height/1".to_owned(),
            header,
            200,
            "height",
            json!(1),
        ),
        (
            format!("/v3/micro-blocks/hash/{encoded}/transactions/count"),
            block,
            200,
            "count",
            json!(1),
        ),
        (
            "/v3/generations/height/9".to_owned(),
            block,
            404,
            "reason",
            json!("Chain too short"),
        ),
    ] {
        let mut gate = output.hold_next();
        let client = tokio::spawn(async move { get(address, &path, "").await });
        assert_eq!(within(gate.entered()).await.unwrap(), status);
        // The HTTP dispatcher has finished. The socket still owns the
        // importer's job and bytes until the response writer returns.
        let jobs = reads.status().unwrap();
        assert_eq!((jobs.active, jobs.waiting), (0, 0));
        assert_eq!(importer.available(), charge);
        assert!(matches!(
            importer.current(),
            Err(ae_sync::chain::Error::Busy)
        ));
        assert!(gate.release());
        let (code, headers, body) = within(client).await.unwrap();
        assert_eq!(code, status);
        let value: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value[field], expected);
        if field == "micro_blocks" {
            assert_eq!(
                headers["etag"],
                format!("\"{}\"", hex::encode_upper(micro.0))
            );
        }
        within(async {
            while importer.available() != available {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    // Cancel a body (not a terminal cache reply) at the same boundary.
    let mut gate = output.hold_next();
    let writer = tokio::spawn(async move {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(b"GET /v3/generations/height/1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut bytes = vec![];
        let _ = socket.read_to_end(&mut bytes).await;
    });
    assert_eq!(within(gate.entered()).await.unwrap(), 200);
    assert_eq!(importer.available(), block);
    drop(other);
    assert_eq!(db.view().unwrap().status(), before);
    let exit = within(running.shutdown()).await.unwrap();
    within(gate.cancelled()).await;
    within(writer).await.unwrap();
    assert!(exit.status().joined && http.status().joined);
    assert_eq!(importer.available(), initial);
}
