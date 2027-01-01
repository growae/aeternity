#[path = "construction/paying.rs"]
mod paying;
use super::*;
use ae_chain::repository::Read;
use ae_node::http::{
    Target,
    construction::{
        Operation,
        schema::{self, Endpoint},
    },
};
use ae_protocol::contracts::Version;
use ae_state::{
    accounts::Account,
    contracts::{Code, Contract, Nonce},
    names::{Name, Pointer, PointerValue},
    oracles::{Oracle, Query},
};
use ae_tx::CanonicalTransaction;
use ae_types::{Id, IdTag};

fn corpus() -> Value {
    fn unpack(v: &Value, pool: &[Value]) -> Value {
        match v {
            Value::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
                unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
            }
            Value::Object(m) => m
                .iter()
                .map(|(k, v)| (k.clone(), unpack(v, pool)))
                .collect(),
            Value::Array(a) => a.iter().map(|v| unpack(v, pool)).collect(),
            _ => v.clone(),
        }
    }
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../fixtures/erlang_http_construction.json"
    ))
    .unwrap();
    unpack(&fixture["root"], fixture["values"].as_array().unwrap())
}
pub(super) fn key(n: u8) -> [u8; 32] {
    let mut key = [0; 32];
    key[31] = n;
    key
}
fn base(corpus: &Value, operation: Operation) -> Value {
    corpus["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["input"]["operation"] == operation.id() && r["input"]["scenario"] == "base")
        .unwrap()["input"]["body"]
        .clone()
}
pub(super) fn initial() -> Trees {
    let mut trees = empty();
    let mut contract = Contract::new(
        AccountPublicKey(key(1)),
        Nonce::Number(&1.into()),
        Version { vm: 7, abi: 3 },
        Code::Inline(vec![0, 255, 1]),
        0.into(),
    )
    .unwrap();
    contract.public_key = key(2);
    trees
        .contracts
        .insert(&contract, &Default::default())
        .unwrap();
    let oracle = Oracle {
        public_key: key(2),
        query_format: b"q".to_vec(),
        response_format: b"r".to_vec(),
        query_fee: 0.into(),
        expires_by: 0.into(),
        abi_version: 0.into(),
    };
    trees.oracles.insert_oracle(&oracle).unwrap();
    let mut query = Query::new(
        Id::new(IdTag::Oracle, key(2)),
        AccountPublicKey(key(1)),
        1.into(),
        vec![],
        0.into(),
        0.into(),
        9.into(),
    )
    .unwrap();
    query.id = key(7);
    trees.oracles.insert_query(&query).unwrap();
    let mut name = Name::new(key(3), AccountPublicKey(key(1)), 0.into());
    name.pointers = vec![Pointer {
        key: b"contract_pubkey".to_vec(),
        value: PointerValue::Id(Id::new(IdTag::Contract, key(2))),
    }];
    trees.names.enter_name(&name).unwrap();
    for n in [1, 2] {
        let mut account = Account::new(AccountPublicKey(key(n)), 100.into());
        account.set_nonce(16.into());
        trees.accounts.enter(&account).unwrap();
    }
    let mut ga = Account::new(AccountPublicKey(key(50)), 100.into());
    ga.set_nonce(23.into());
    // Missing authorization contract deliberately proves nonce lookup does not
    // resolve GA authentication code or query the pool for generalized accounts.
    ga.attach_authorization(Id::new(IdTag::Contract, key(51)), [9; 32])
        .unwrap();
    trees.accounts.enter(&ga).unwrap();
    trees
}
pub(super) fn prepared(lab: &Lab, persist: bool, debug: bool, trees: &Trees) -> node::Prepared {
    prepared_with_forks(lab, persist, debug, trees, json!({"1":0,"6":1}))
}
pub(super) fn prepared_with_forks(
    lab: &Lab,
    persist: bool,
    debug: bool,
    trees: &Trees,
    hard_forks: Value,
) -> node::Prepared {
    prepared_with_forks_and_reward_delay(lab, persist, debug, trees, hard_forks, None)
}

pub(super) fn prepared_with_forks_and_reward_delay(
    lab: &Lab,
    persist: bool,
    debug: bool,
    trees: &Trees,
    hard_forks: Value,
    reward_delay: Option<u64>,
) -> node::Prepared {
    // A custom prefund file is also applied at numeric allocation forks.
    // Seed only genesis for histories that cross Minerva, Fortuna or Lima.
    let mut system = json!({"dev_mode":true});
    if ["2", "3", "4"]
        .iter()
        .any(|version| hard_forks.get(*version).is_some())
    {
        let genesis = "data/aecore/.genesis/accounts_test.json";
        let initial = std::fs::read(lab.0.join("alloc.json")).unwrap();
        if lab.0.join(genesis).exists() {
            assert_eq!(std::fs::read(lab.0.join(genesis)).unwrap(), initial);
        } else {
            fork_presets::write(&lab.0.join("data"), b"ae_configured_services");
            lab.write(genesis, initial);
        }
    } else {
        system["custom_prefunded_accs_file"] = json!("alloc.json");
    }
    let mut settings = json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":system,
        "chain":{"persist":persist,"hard_forks":hard_forks,"consensus":{"0":{"type":"on_demand"}}},
        "http":{"internal":{"debug_endpoints":debug}}
    });
    if let Some(delay) = reward_delay {
        settings["mining"] = json!({"beneficiary_reward_delay":delay});
    }
    let config = Configuration::from_value(settings).unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &config.resolve(&context).unwrap(),
        None,
        &lab.0,
        trees,
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    node::Prepared::new(open, Default::default()).unwrap()
}
fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["internal".into()].into(),
        ..config()
    }
}
async fn post(address: SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    post_at(address, path, body, Some("0")).await
}
async fn post_at(
    address: SocketAddr,
    path: &str,
    body: &Value,
    height: Option<&str>,
) -> (u16, Value) {
    let raw = body.to_string();
    let (code, headers, bytes) = request(address, &format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: https://client.example\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{raw}",raw.len())).await;
    if !bytes.is_empty() {
        assert_eq!(
            headers["access-control-allow-origin"],
            "https://client.example"
        );
        assert_eq!(headers.get("x-ae-height").map(String::as_str), height);
    }
    (
        code,
        if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        },
    )
}
fn native_expected(
    endpoint: Endpoint,
    raw: &[u8],
    row: &Value,
    v3: bool,
    query: &str,
) -> (u16, Value) {
    let result = schema::request(
        endpoint,
        schema::Body::Complete(raw),
        v3,
        query,
        Default::default(),
    )
    .and_then(|parsed| {
        schema::render(
            endpoint,
            row["code"].as_u64().unwrap() as u16,
            row["body"].clone(),
            v3,
            parsed.strings,
            Default::default(),
        )
    });
    match result {
        Ok(body) => (row["code"].as_u64().unwrap() as u16, body),
        Err(e) => {
            let (code, body) = e.response_parts();
            (
                code,
                if body.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&body).unwrap()
                },
            )
        }
    }
}

#[tokio::test]
async fn construction_http_matches_native_unsigned_builders_on_both_storage_modes() {
    let corpus = corpus();
    for persist in [false, true] {
        let lab = Lab::new();
        let prepared = prepared(&lab, persist, true, &initial());
        let db = prepared.configured().chain().database().clone();
        assert_eq!(db.is_persistent(), persist);
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running.listen_http(internal()).await.unwrap();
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
        let submitted = pool.info().submitted;
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        let mut successful = std::collections::BTreeSet::new();
        let mut compared = 0;
        for row in corpus["rows"].as_array().unwrap() {
            let i = &row["input"];
            if i["failure"] != "none"
                || i["state"] != "present"
                || !i["undefined"].as_array().unwrap().is_empty()
                || (i["scenario"] != "base" && !row["trace"].as_array().unwrap().is_empty())
            {
                continue;
            }
            let endpoint = Endpoint::from_id(i["operation"].as_str().unwrap()).unwrap();
            let raw = serde_json::to_vec(&i["body"]).unwrap();
            for v3 in [false, true] {
                let query = if v3 {
                    "int-as-string=true"
                } else {
                    "int-as-string=invalid"
                };
                let path = format!(
                    "/{}{}?{query}",
                    if v3 { "v3" } else { "v2" },
                    endpoint.path(v3)
                );
                let expected = native_expected(endpoint, &raw, row, v3, query);
                let actual = post(server.status().address, &path, &i["body"]).await;
                assert_eq!(
                    actual, expected,
                    "native row {} {} persist={persist} v3={v3}",
                    i["id"], i["operation"]
                );
                if actual.0 == 200 {
                    successful.insert(endpoint.id());
                }
                compared += 1;
            }
        }
        assert!(compared > 1000, "{compared}");
        println!("native construction HTTP comparisons: {compared}, persistent={persist}");
        assert_eq!(successful.len(), 21);
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        assert_eq!(pool.info().submitted, submitted);
        assert_eq!(pool.account_query_usage(), (0, 0));
        assert_eq!(
            ae_storage::snapshots::Owner::current(&db)
                .unwrap()
                .live_snapshots(),
            0
        );
        assert!(within(running.shutdown()).await.unwrap().status().joined);
    }
}

#[tokio::test]
async fn construction_http_resolves_named_contracts_at_ceres() {
    use ae_chain::name::{Error as NameError, Reader};

    let corpus = corpus();
    let present = corpus["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["input"]["scenario"] == "named-contract:present")
        .unwrap();
    let mut call = present["input"]["body"].clone();
    assert_eq!(call["contract_id"], api::encode(ApiType::Name, &key(5)));

    let mut trees = initial();
    trees.names = Default::default();
    trees.oracles = Default::default();
    let contract = Id::new(IdTag::Contract, key(2));
    let target = PointerValue::Id(contract);
    // Matching the exact ID bytes tests whether resolution respects the data tag.
    let data = PointerValue::Data(contract.to_bytes().to_vec());
    for (n, label, value) in [
        (5, "contract_pubkey", target.clone()),
        (7, "contract_pubkey", target.clone()),
        (8, "CONTRACT_PUBKEY", target),
        (9, "contract_pubkey", data),
    ] {
        let mut name = Name::new(key(n), AccountPublicKey(key(1)), 1000.into());
        if n == 7 {
            name.status = b"revoked".to_vec();
        }
        name.pointers = vec![
            Pointer {
                key: b"metadata".to_vec(),
                value: PointerValue::Data(vec![]),
            },
            Pointer {
                key: label.as_bytes().to_vec(),
                value,
            },
        ];
        trees.names.enter_name(&name).unwrap();
    }
    let lab = Lab::new();
    let prepared = prepared(&lab, false, true, &trees);
    let db = prepared.configured().chain().database().clone();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    info::mine(&h, 1, Kind::Key).await;
    {
        let view = db.view().unwrap();
        let header = view.require_header(view.status().tip.unwrap()).unwrap();
        assert_eq!(header.common().version, 6);
    }
    let server = running.listen_http(internal()).await.unwrap();
    let address = server.status().address;
    let path = "/v3/debug/contracts/call";
    let height = Some("1");
    assert_eq!(
        post_at(address, path, &call, height).await,
        (200, present["body"].clone())
    );
    // Confirm each distinct lookup failure survived the fork before checking
    // the constructor's shared 404 response for those failures.
    for (n, cause) in [
        (6, NameError::NotPresent),
        (7, NameError::Revoked),
        (8, NameError::PointerNotFound),
    ] {
        assert_eq!(
            Reader::new(&db.view().unwrap(), Default::default())
                .unwrap()
                .resolve_namehash(b"contract_pubkey", &key(n)),
            Err(cause)
        );
        let id = api::encode(ApiType::Name, &key(n));
        call["contract_id"] = json!(id);
        assert_eq!(
            post_at(address, path, &call, height).await,
            (
                404,
                json!({"reason":format!("Could not resolve contract address for '{id}'")})
            )
        );
    }
    call["contract_id"] = json!(api::encode(ApiType::Name, &key(9)));
    assert_eq!(
        post_at(address, path, &call, height).await,
        (500, json!({"reason":"Internal server error"}))
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn construction_http_uses_live_nonce_state_pool_and_replacement_without_submitting() {
    let corpus = corpus();
    for persist in [false, true] {
        let lab = Lab::new();
        let prepared = prepared(&lab, persist, true, &initial());
        let db = prepared.configured().chain().database().clone();
        let tx = transfer_with_nonce(prepared.configured(), 4);
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running.listen_http(internal()).await.unwrap();
        let address = server.status().address;
        let workers = h.pow().unwrap().workers().unwrap();
        let pool = workers.bindings().admission.current().unwrap().client;
        let mut spend = base(&corpus, Operation::Spend);
        spend["amount"] = json!(7);
        spend["fee"] = json!(100_000_000_000_000u64);
        spend["sender_id"] = json!(api::encode(
            ApiType::AccountPubkey,
            payer().public_key().as_ref()
        ));
        spend["recipient_id"] = json!(api::encode(ApiType::AccountPubkey, &[43; 32]));
        spend["ttl"] = json!(0);
        spend.as_object_mut().unwrap().remove("nonce");
        let path = "/v3/debug/transactions/spend";
        let nonce = |body: &Value| {
            let bytes = api::decode_as(ApiType::Transaction, body["tx"].as_str().unwrap()).unwrap();
            let tx = ae_tx::Transaction::decode(&bytes).unwrap();
            tx.view().nonce()
        };
        let first = post(address, path, &spend).await;
        assert_eq!(first.0, 200, "{first:?}");
        assert_eq!(nonce(&first.1), 1.into());
        pool.push(tx, ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        let submitted = pool.info().submitted;
        assert_eq!(nonce(&post(address, path, &spend).await.1), 5.into());
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        spend["sender_id"] = json!(api::encode(ApiType::AccountPubkey, &key(1)));
        assert_eq!(nonce(&post(address, path, &spend).await.1), 17.into());
        spend["sender_id"] = json!(api::encode(ApiType::AccountPubkey, &key(50)));
        let pool_calls = pool.info().submitted;
        assert_eq!(nonce(&post(address, path, &spend).await.1), 0.into());
        assert_eq!(pool.info().submitted, pool_calls);
        spend["sender_id"] = json!(api::encode(ApiType::AccountPubkey, &key(60)));
        assert_eq!(
            post(address, path, &spend).await,
            (404, json!({"reason":"Account of sender_id not found"}))
        );
        spend["nonce"] = json!(37);
        assert_eq!(nonce(&post(address, path, &spend).await.1), 37.into());
        spend["version"] = json!(1);
        spend["tx"] = json!("ignored existing extra key");
        assert_eq!(nonce(&post(address, path, &spend).await.1), 37.into());
        let mut call = base(&corpus, Operation::ContractCall);
        call["contract_id"] = json!(api::encode(ApiType::Name, &key(3)));
        let named = post(address, "/v3/debug/contracts/call", &call).await;
        assert_eq!(named.0, 200, "{named:?}");
        let decoded = ae_tx::WireTransaction::decode(
            &api::decode_as(ApiType::Transaction, named.1["tx"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        assert!(
            decoded
                .encode()
                .windows(33)
                .any(|w| w == Id::new(IdTag::Name, key(3)).to_bytes())
        );
        call["contract_id"] = json!(api::encode(ApiType::ContractPubkey, &key(60)));
        assert_eq!(
            post(address, "/v3/debug/contracts/call", &call).await.0,
            404
        );
        let mut query = base(&corpus, Operation::OracleQuery);
        query["oracle_id"] = json!(api::encode(ApiType::OraclePubkey, &key(60)));
        assert_eq!(
            post(address, "/v3/debug/oracles/query", &query).await.0,
            404
        );
        query["oracle_id"] = json!(api::encode(ApiType::Name, &key(60)));
        assert_eq!(
            post(address, "/v3/debug/oracles/query", &query).await.0,
            200
        );
        let mut response = base(&corpus, Operation::OracleResponse);
        response["query_id"] = json!(api::encode(ApiType::OracleQueryId, &key(60)));
        assert_eq!(
            post(address, "/v3/debug/oracles/respond", &response)
                .await
                .0,
            404
        );
        assert_eq!(pool.info().submitted, submitted + 2); // Two basic nonce reads; GA and explicit nonce skip the pool.
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        let generation = workers.status().admission_generation;
        let command = h.commands().unwrap().number;
        workers
            .restart(ae_sync::runtime::workers::Child::Admission, generation)
            .unwrap()
            .wait()
            .await
            .unwrap();
        within(async {
            while !h.status().ready || h.commands().is_none_or(|c| c.number <= command) {
                h.changed().await.unwrap();
            }
        })
        .await;
        spend["sender_id"] = json!(api::encode(
            ApiType::AccountPubkey,
            payer().public_key().as_ref()
        ));
        spend.as_object_mut().unwrap().remove("nonce");
        assert_eq!(nonce(&post(address, path, &spend).await.1), 5.into());
        h.importer().unwrap().stop();
        let retired = post_at(address, path, &spend, None).await;
        assert_eq!(retired, (503, json!({"reason":"Not yet started"})));
        // Request validation still precedes the unavailable dispatcher.
        assert_eq!(post_at(address, path, &json!({}), None).await.0, 400);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
    }
}

#[tokio::test]
async fn construction_http_debug_gates_precede_body_and_query_validation() {
    let corpus = corpus();
    for debug in [false, true] {
        let lab = Lab::new();
        let prepared = prepared(&lab, false, debug, &initial());
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let servers = running
            .listen_http_group(
                vec![
                    internal(),
                    Config {
                        groups: ["external".into(), "debug".into()].into(),
                        ..config()
                    },
                ],
                None,
            )
            .await
            .unwrap();
        let address = servers[0].status().address;
        for operation in Operation::ALL {
            for v3 in [false, true] {
                let endpoint = Endpoint::Transaction(operation);
                let path = format!(
                    "/{}{}?int-as-string=invalid",
                    if v3 { "v3" } else { "v2" },
                    endpoint.path(v3)
                );
                let actual = post(address, &path, &json!({})).await;
                assert_eq!(
                    actual.0,
                    if debug { 400 } else { 403 },
                    "{path}: {actual:?}"
                );
                assert_eq!(
                    post(
                        servers[1].status().address,
                        &path,
                        &base(&corpus, operation)
                    )
                    .await
                    .0,
                    404
                );
                let raw =
                    format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
                let get = request(address, &raw).await;
                assert_eq!(get.0, 405);
                assert_eq!(get.1["allow"], "POST");
                let options = raw.replacen("GET ", "OPTIONS ", 1);
                assert_eq!(request(address, &options).await.0, 200);
            }
        }
        if debug {
            let body = base(&corpus, Operation::ContractCreate);
            assert_eq!(
                post(
                    address,
                    "/v3/debug/contracts/create?int-as-string=invalid",
                    &body
                )
                .await,
                (500, Value::Null)
            );
            assert_eq!(
                post(
                    address,
                    "/v2/debug/contracts/create?int-as-string=invalid",
                    &body
                )
                .await
                .0,
                200
            );
        }
        // The authenticated builder uses the same debug gate before validation.
        assert_eq!(
            post(address, "/v3/debug/transactions/paying-for", &json!({}))
                .await
                .0,
            if debug { 400 } else { 403 }
        );
        assert!(within(running.shutdown()).await.unwrap().status().joined);
    }
}

#[tokio::test]
async fn construction_http_body_credit_survives_backpressure_and_releases_on_disconnect_and_shutdown()
 {
    let lab = Lab::new();
    let prepared = prepared(&lab, false, true, &initial());
    let db = prepared.configured().chain().database().clone();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let server = running.listen_http(internal()).await.unwrap();
    let address = server.status().address;
    let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
    let mut held = TcpStream::connect(address).await.unwrap();
    held.write_all(b"POST /v3/debug/contracts/create HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 10000\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    let mut interim = [0; 25];
    within(held.read_exact(&mut interim)).await.unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    let raw = "POST /v3/debug/contracts/create HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}";
    let overloaded = request(address, raw).await;
    assert_eq!(overloaded.0, 503);
    assert_eq!(overloaded.1["retry-after"], "3");
    assert_eq!(
        serde_json::from_slice::<Value>(&overloaded.2).unwrap(),
        json!({"reason":"Temporary overload"})
    );
    drop(held);
    within(async {
        loop {
            let response = request(address, raw).await;
            if response.0 == 400 {
                break;
            }
            assert_eq!(response.0, 503);
            tokio::task::yield_now().await;
        }
    })
    .await;
    let body = base(&corpus(), Operation::ContractCreate);
    assert_eq!(
        post(address, "/v3/debug/contracts/create", &body).await.0,
        200
    );
    let mut held = TcpStream::connect(address).await.unwrap();
    held.write_all(b"POST /v3/debug/contracts/create HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 10000\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    within(held.read_exact(&mut interim)).await.unwrap();
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
        before
    );
    assert_eq!(
        ae_storage::snapshots::Owner::current(&db).err(),
        Some(ae_storage::snapshots::Error::NotRunning)
    );
}
