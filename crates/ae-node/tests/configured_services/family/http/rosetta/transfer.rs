use super::*;

const FEE: u64 = 20_000_000_000_000;
const PAYMENT: u64 = 7;
const PAYER_BALANCE: u64 = 1_000_000_000_000_000_000;
const RECIPIENT_BALANCE: u64 = 100;

async fn ok(address: SocketAddr, path: &str, body: &Value, height: &str) -> Value {
    let (code, reply) = post_height(address, path, body, Some(height)).await;
    assert_eq!(code, 200, "{path} at {height} returned {reply}");
    reply
}

fn amount(value: impl ToString) -> Value {
    json!({"value":value.to_string(),"currency":{"symbol":"AE","decimals":18}})
}

fn movement(index: usize, account: &str, value: i64) -> Value {
    json!({
        "operation_identifier":{"index":index},
        "type":"Spend.amount",
        "account":{"address":account},
        "amount":amount(value)
    })
}

async fn construct(
    offline: SocketAddr,
    online: SocketAddr,
    net: &Value,
    sender: &str,
    recipient: &str,
) -> (Value, Hash256) {
    let key = payer();
    let public =
        json!({"hex_bytes":hex::encode(key.public_key().as_ref()),"curve_type":"edwards25519"});
    let derived = ok(
        offline,
        "/construction/derive",
        &json!({"network_identifier":net,"public_key":public}),
        "1",
    )
    .await;
    assert_eq!(
        derived,
        json!({"address":sender,"account_identifier":{"address":sender}})
    );
    let ops = json!([
        movement(0, sender, -(PAYMENT as i64)),
        movement(1, recipient, PAYMENT as i64)
    ]);
    let mut intent = json!({"network_identifier":net,"operations":ops});
    let prep = ok(offline, "/construction/preprocess", &intent, "1").await;
    assert_eq!(prep, json!({"options":{"from":sender}}));
    let quote = ok(
        online,
        "/construction/metadata",
        &json!({"network_identifier":net,"options":prep["options"]}),
        "1",
    )
    .await;
    assert_eq!(
        quote,
        json!({"metadata":{"nonce":1,"fee":FEE.to_string()},"suggested_fee":[amount(FEE)]})
    );
    intent["metadata"] = quote["metadata"].clone();
    let payloads = ok(offline, "/construction/payloads", &intent, "1").await;
    let unsigned = &payloads["unsigned_transaction"];
    let bytes = api::decode_as(ApiType::Transaction, unsigned.as_str().unwrap()).unwrap();
    let mut expected = net["network"].as_str().unwrap().as_bytes().to_vec();
    expected.extend_from_slice(ae_crypto::blake2b_256(&bytes).as_ref());
    assert_eq!(
        payloads["payloads"],
        json!([{"account_identifier":derived["account_identifier"],"hex_bytes":hex::encode_upper(expected),"signature_type":"ed25519"}])
    );
    let parsed = ok(
        offline,
        "/construction/parse",
        &json!({"network_identifier":net,"signed":false,"transaction":unsigned}),
        "1",
    )
    .await;
    assert_eq!(
        parsed,
        json!({"operations":ops,"account_identifier_signers":[]})
    );
    let mut signing = payloads["payloads"][0].clone();
    let signature = key.sign(&hex::decode(signing["hex_bytes"].as_str().unwrap()).unwrap());
    // Native combine requires the legacy address field in addition to account_identifier.
    signing["address"] = derived["address"].clone();
    let combined = ok(offline, "/construction/combine", &json!({
        "network_identifier":net,"unsigned_transaction":unsigned,
        "signatures":[{"hex_bytes":hex::encode(signature.as_ref()),"public_key":public,"signature_type":"ed25519","signing_payload":signing}]
    }),"1").await;
    let encoded = &combined["signed_transaction"];
    let signed = ae_tx::SignedTransaction::<ae_tx::Transaction>::decode(
        &api::decode_as(ApiType::Transaction, encoded.as_str().unwrap()).unwrap(),
    )
    .unwrap();
    assert_eq!(signed.signatures(), &[signature]);
    assert_eq!(signed.transaction().view().encode(), bytes);
    let parsed = ok(
        offline,
        "/construction/parse",
        &json!({"network_identifier":net,"signed":true,"transaction":encoded}),
        "1",
    )
    .await;
    assert_eq!(
        parsed,
        json!({"operations":ops,"account_identifier_signers":[derived["account_identifier"]]})
    );
    let request = json!({"network_identifier":net,"signed_transaction":encoded});
    let identified = ok(offline, "/construction/hash", &request, "1").await;
    assert_eq!(
        identified,
        json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash,signed.hash().as_ref())}})
    );
    assert_eq!(
        ok(online, "/construction/submit", &request, "1").await,
        identified
    );
    (identified["transaction_identifier"].clone(), signed.hash())
}

#[tokio::test]
async fn constructed_transfer_keeps_one_hash_through_submission_mining_and_closing_balances() {
    let lab = Lab::new();
    let prepared = construction::prepared(&lab, false, false, &construction::initial());
    let db = prepared.configured().chain().database().clone();
    let net = json!({"blockchain":"aeternity","network":"ae_configured_services"});
    let sender = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let recipient = api::encode(ApiType::AccountPubkey, &construction::key(1));
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    info::mine(&handle, 1, Kind::Key).await;
    let genesis = db.view().unwrap().identity().genesis;
    let key = db.view().unwrap().canonical_key(1).unwrap().unwrap();
    let parent = json!({"index":0,"hash":api::encode(ApiType::KeyBlockHash,genesis.as_ref())});
    let block = json!({"index":1,"hash":api::encode(ApiType::KeyBlockHash,key.as_ref())});
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    pool.set_minimum_miner_gas_price(1_000_000_000u64.into())
        .unwrap()
        .await
        .unwrap();
    let servers = running
        .listen_http_group(
            [Target::Rosetta, Target::RosettaOffline]
                .into_iter()
                .map(|target| Config {
                    target,
                    groups: ["Network", "Account", "Construction", "Mempool", "Block"]
                        .into_iter()
                        .map(str::to_owned)
                        .collect(),
                    timeout: Duration::from_secs(10),
                    ..config()
                })
                .collect(),
            Some(transactions::worker()),
        )
        .await
        .unwrap();
    let online = servers[0].status().address;
    let offline = servers[1].status().address;
    let request = json!({"network_identifier":net});
    let (id, hash) = construct(offline, online, &net, &sender, &recipient).await;
    assert_eq!(
        ok(online, "/mempool", &request, "1").await,
        json!({"transaction_identifiers":[id]})
    );
    let mut fee = movement(0, &sender, -(FEE as i64));
    fee["type"] = json!("Chain.fee");
    let mut operations = json!([
        fee,
        movement(1, &sender, -(PAYMENT as i64)),
        movement(2, &recipient, PAYMENT as i64)
    ]);
    for op in operations.as_array_mut().unwrap() {
        op["status"] = json!("SUCCESS");
    }
    let tx = json!({"transaction_identifier":id,"operations":operations});
    let pending = json!({"network_identifier":net,"transaction_identifier":id});
    assert_eq!(
        ok(online, "/mempool/transaction", &pending, "1").await,
        json!({"transaction":tx})
    );
    info::mine(&handle, 1, Kind::Micro).await;
    let location = db.view().unwrap().location(hash).unwrap().unwrap();
    let micro = db.view().unwrap().block(location).unwrap().unwrap();
    assert!(
        matches!(micro,ae_chain::block::Block::Micro(ref b) if b.transactions.len()==1 && b.transactions[0].hash()==hash)
    );
    let balances = [
        (&sender, PAYER_BALANCE, PAYER_BALANCE - FEE - PAYMENT),
        (&recipient, RECIPIENT_BALANCE, RECIPIENT_BALANCE + PAYMENT),
    ];
    let account =
        |address: &str| json!({"network_identifier":net,"account_identifier":{"address":address}});
    // Open microblock effects become visible to accountBalance only at the next key.
    for (who, before, _) in balances {
        assert_eq!(
            ok(online, "/account/balance", &account(who), "1").await,
            json!({"block_identifier":parent,"balances":[amount(before)]})
        );
    }
    info::mine(&handle, 1, Kind::Key).await;
    assert_eq!(
        ok(online, "/mempool", &request, "2").await,
        json!({"transaction_identifiers":[]})
    );
    assert_eq!(
        ok(online, "/network/status", &request, "2").await["current_block_identifier"],
        block
    );
    let selected =
        json!({"network_identifier":net,"block_identifier":block,"transaction_identifier":id});
    assert_eq!(
        ok(online, "/block/transaction", &selected, "2").await,
        json!({"transaction":tx})
    );
    let generation = ok(
        online,
        "/block",
        &json!({"network_identifier":net,"block_identifier":{"index":1}}),
        "2",
    )
    .await;
    assert_eq!(generation["block"]["block_identifier"], block);
    assert_eq!(generation["block"]["parent_block_identifier"], parent);
    assert_eq!(generation["block"]["transactions"], json!([tx]));
    for (who, before, after) in balances {
        let mut query = account(who);
        let expected = json!({"block_identifier":block,"balances":[amount(after)]});
        assert_eq!(ok(online, "/account/balance", &query, "2").await, expected);
        for selector in [json!({"index":1}), json!({"hash":block["hash"]})] {
            query["block_identifier"] = selector;
            assert_eq!(ok(online, "/account/balance", &query, "2").await, expected);
        }
        query["block_identifier"] = json!({"index":0});
        assert_eq!(
            ok(online, "/account/balance", &query, "2").await,
            json!({"block_identifier":parent,"balances":[amount(before)]})
        );
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(servers.iter().all(|s| s.status().joined));
}
