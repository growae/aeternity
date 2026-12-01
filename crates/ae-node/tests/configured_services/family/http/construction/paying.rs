use super::*;
use ae_state::channels::{Channel, Delegates, Nonce as ChannelNonce};
fn signer(n: u8) -> Ed25519SecretKey {
    Ed25519SecretKey::from_seed(&key(n))
}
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
    let v: Value = serde_json::from_str(include_str!(
        "../../../../fixtures/erlang_http_paying_live.json"
    ))
    .unwrap();
    unpack(&v["root"], v["values"].as_array().unwrap())
}
fn trees() -> Trees {
    let mut trees = initial();
    trees.oracles = Default::default();
    for n in [1, 2, 3] {
        let mut account = Account::new(signer(n).public_key(), 100.into());
        account.set_nonce(16.into());
        trees.accounts.enter(&account).unwrap();
    }
    let oracle = Oracle {
        public_key: signer(1).public_key().0,
        query_format: b"q".to_vec(),
        response_format: b"r".to_vec(),
        query_fee: 0.into(),
        expires_by: 1000.into(),
        abi_version: 0.into(),
    };
    trees.oracles.insert_oracle(&oracle).unwrap();
    let mut other = oracle.clone();
    other.public_key = key(2);
    trees.oracles.insert_oracle(&other).unwrap();
    let mut query = Query::new(
        Id::new(IdTag::Oracle, oracle.public_key),
        signer(1).public_key(),
        1.into(),
        vec![],
        0.into(),
        1000.into(),
        9.into(),
    )
    .unwrap();
    query.id = key(7);
    trees.oracles.insert_query(&query).unwrap();
    let a = Account::new(signer(1).public_key(), 100.into());
    let b = Account::new(signer(2).public_key(), 100.into());
    let mut ch = Channel::new(
        &a,
        100.into(),
        &b,
        100.into(),
        7.into(),
        Delegates::Separate {
            initiator: vec![],
            responder: vec![],
        },
        key(0).to_vec(),
        10.into(),
        ChannelNonce::Number(&1.into()),
        ae_protocol::Protocol::Iris,
        1.into(),
    )
    .unwrap();
    for n in [1, 101] {
        ch.public_key = key(n);
        trees.channels.enter(&ch).unwrap();
    }
    trees
}
#[tokio::test]
async fn construction_http_paying_matches_native_signatures_channels_and_historical_protocols() {
    let corpus = corpus();
    let rows = corpus["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 420);
    for persist in [false, true] {
        for protocol in [1, 6] {
            let lab = Lab::new();
            let prepared = prepared(&lab, persist, true, &trees());
            let db = prepared.configured().chain().database().clone();
            let mut running = prepared
                .launch(commands(&lab), || Ok(Default::default()))
                .unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            if protocol == 6 {
                info::mine(&h, 1, Kind::Key).await;
            }
            let height = Some(if protocol == 1 { "0" } else { "1" });
            {
                let view = db.view().unwrap();
                assert_eq!(
                    view.require_header(view.status().tip.unwrap())
                        .unwrap()
                        .common()
                        .version,
                    protocol as u32
                );
            }
            let server = running.listen_http(internal()).await.unwrap();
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
            let submitted = pool.info().submitted;
            let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
            let mut successes = std::collections::BTreeSet::new();
            let mut count = 0;
            for row in rows.iter().filter(|r| r["input"]["protocol"] == protocol) {
                for v3 in [false, true] {
                    let endpoint = Endpoint::PayingFor;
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
                    let mut expected = row.clone();
                    expected["body"] = row["result"].clone();
                    let expected = native_expected(
                        endpoint,
                        &serde_json::to_vec(&row["body"]).unwrap(),
                        &expected,
                        v3,
                        query,
                    );
                    let actual = post_at(address, &path, &row["body"], height).await;
                    assert_eq!(
                        actual, expected,
                        "{} {} protocol={protocol} persist={persist} v3={v3}",
                        row["input"]["operation"], row["input"]["mode"]
                    );
                    if actual.0 == 200 {
                        successes.insert((row["input"]["operation"].as_str().unwrap(), v3));
                    }
                    count += 1;
                }
            }
            assert_eq!(successes.len(), 42);
            assert_eq!(count, 420);
            // Both nonce reads use actual account state/pool, independently of authentication.
            let base = rows
                .iter()
                .find(|r| {
                    r["input"]["operation"] == "PostSpend"
                        && r["input"]["mode"] == "inner"
                        && r["input"]["protocol"] == protocol
                })
                .unwrap();
            for prefix in ["v2", "v3"] {
                let mut unversioned = base["body"].clone();
                unversioned["tx"]["tx"]
                    .as_object_mut()
                    .unwrap()
                    .remove("version");
                assert_eq!(
                    post_at(
                        address,
                        &format!("/{prefix}/debug/transactions/paying-for"),
                        &unversioned,
                        height
                    )
                    .await
                    .0,
                    400
                );
            }
            let mut body = base["body"].clone();
            body.as_object_mut().unwrap().remove("nonce");
            let (code, result) =
                post_at(address, "/v3/debug/transactions/paying-for", &body, height).await;
            assert_eq!(code, 200, "{result}");
            let bytes =
                api::decode_as(ApiType::Transaction, result["tx"].as_str().unwrap()).unwrap();
            let tx = ae_tx::Transaction::decode(&bytes).unwrap();
            assert_eq!(tx.view().nonce(), 17.into());
            body["payer_id"] = json!(api::encode(ApiType::AccountPubkey, &key(77)));
            assert_eq!(
                post_at(address, "/v3/debug/transactions/paying-for", &body, height).await,
                (404, json!({"reason":"Account of payer_id not found"}))
            );
            let mut missing = base["body"].clone();
            missing["tx"]["signatures"] = json!([]);
            assert_eq!(
                post_at(
                    address,
                    "/v3/debug/transactions/paying-for",
                    &missing,
                    height
                )
                .await,
                (400, json!({"reason":"Inner tx: invalid authentication"}))
            );
            assert_eq!(
                db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
                before
            );
            assert_eq!(pool.info().submitted, submitted + 1);
            assert_eq!(pool.account_query_usage(), (0, 0));
            assert_eq!(
                ae_storage::snapshots::Owner::current(&db)
                    .unwrap()
                    .live_snapshots(),
                0
            );
            h.importer().unwrap().stop();
            assert_eq!(
                post_at(
                    address,
                    "/v3/debug/transactions/paying-for",
                    &base["body"],
                    None
                )
                .await,
                (503, json!({"reason":"Not yet started"}))
            );
            assert!(within(running.shutdown()).await.unwrap().status().joined);
        }
    }
}
