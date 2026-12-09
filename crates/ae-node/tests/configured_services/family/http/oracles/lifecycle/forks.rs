use super::*;

fn typed_data(abi: u64) -> (Value, Vec<u8>, Vec<u8>, Vec<u8>) {
    if abi == 1 {
        // Original oracle ABI corpus: canonical word type, integer1 and integer7.
        let mut format = vec![0; 64];
        format[31] = 32;
        let mut query = vec![0; 32];
        query[31] = 1;
        let mut response = vec![0; 32];
        response[31] = 7;
        (
            json!(api::encode(ApiType::ContractBytearray, &format)),
            format,
            query,
            response,
        )
    } else {
        assert_eq!(abi, 3);
        // Native builder decodes cb_ formats for ABI1 only. The ABI3 integer
        // type is raw byte7 in the request; the read API returns it as cb_.
        (json!("\u{7}"), vec![7], vec![0], vec![0])
    }
}

async fn advance(h: &node::Handle, client: &mut Client, height: &mut u64, to: u64, abi: u64) {
    while *height < to {
        mine(h, Kind::Key).await;
        *height += 1;
    }
    assert_eq!(*height, to);
    client.hashed = abi == 3 || *height >= 4;
    let protocol = if abi == 1 {
        match *height {
            1 => 2,
            2..=3 => 3,
            4..=5 => 4,
            6..=7 => 5,
            _ => 6,
        }
    } else {
        match *height {
            1..=2 => 4,
            3..=4 => 5,
            _ => 6,
        }
    };
    let block = get(client.external, "/v3/key-blocks/current").await;
    assert_eq!(block.0, 200, "{}", block.2);
    assert_eq!(block.2["height"], to);
    assert_eq!(block.2["version"], protocol);
}

async fn typed_lifecycle(abi: u64) {
    let (request_format, format, query_bytes, response_bytes) = typed_data(abi);
    for persist in [false, true] {
        let lab = Lab::new();
        let sender = payer();
        let owner = Ed25519SecretKey::from_seed(&[71; 32]);
        lab.write(
            "alloc.json",
            serde_json::to_vec(&json!({
                api::encode(ApiType::AccountPubkey, &sender.public_key().0):BALANCE,
                api::encode(ApiType::AccountPubkey, &owner.public_key().0):BALANCE
            }))
            .unwrap(),
        );
        let forks = if abi == 1 {
            json!({"1":0,"2":1,"3":2,"4":4,"5":6,"6":8})
        } else {
            json!({"1":0,"4":1,"5":3,"6":5})
        };
        let load =
            || construction::prepared_with_forks(&lab, persist, true, &empty(), forks.clone());
        let prepared = load();
        assert_eq!(
            prepared.configured().chain().database().is_persistent(),
            persist
        );
        let prefix = prepared
            .configured()
            .chain()
            .settings()
            .profile()
            .signing_prefix(false);
        assert_eq!(prefix, b"ae_configured_services");
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        assert!(h.connections().is_none());
        let [mut public, mut builders]: [ae_node::http::Handle; 2] = running
            .listen_http_group(vec![external(), internal()], None)
            .await
            .unwrap()
            .try_into()
            .ok()
            .unwrap();
        let mut client = Client {
            internal: builders.status().address,
            external: public.status().address,
            prefix,
            hashed: abi == 3,
        };
        let oracle = api::encode(ApiType::OraclePubkey, &owner.public_key().0);
        let path = format!("/v3/oracles/{oracle}");
        let mut height = 0;
        advance(&h, &mut client, &mut height, 1, abi).await;
        let mut body = registration(&owner, 30);
        body["abi_version"] = json!(abi);
        body["query_format"] = request_format.clone();
        body["response_format"] = request_format.clone();
        let registered = client
            .submit(Operation::OracleRegister, body, &owner, 1)
            .await;
        let TransactionLeaf::Oracle(tx) = registered.transaction().leaf() else {
            panic!("oracle")
        };
        let ae_tx::OracleOperation::Register {
            query_format,
            response_format,
            ..
        } = tx.operation()
        else {
            panic!("register")
        };
        assert_eq!(query_format, &format);
        assert_eq!(response_format, &format);
        mine(&h, Kind::Micro).await;
        client.accepted(&registered, 1).await;
        let mut owner_nonce = 1;
        let mut oracle_ttl = 31;
        let mut ids = vec![];
        let mut history = vec![(registered, 1)];
        let stages = if abi == 1 {
            [(2, 4), (6, 6), (8, 8)]
        } else {
            [(1, 2), (3, 3), (5, 5)]
        };
        for (index, (query_height, response_height)) in stages.into_iter().enumerate() {
            advance(&h, &mut client, &mut height, query_height, abi).await;
            if abi == 1 && index == 1 {
                owner_nonce += 1;
                let extended = client
                    .submit(
                        Operation::OracleExtend,
                        json!({"oracle_id":oracle,
                    "oracle_ttl":{"type":"delta","value":4},"fee":FEE}),
                        &owner,
                        owner_nonce,
                    )
                    .await;
                mine(&h, Kind::Micro).await;
                client.accepted(&extended, height).await;
                history.push((extended, height));
                oracle_ttl += 4;
            }
            let metadata = get(client.external, &path).await;
            assert_eq!(metadata.0, 200, "{}", metadata.2);
            assert_eq!(metadata.2["abi_version"], abi);
            assert_eq!(metadata.2["ttl"], oracle_ttl);
            for field in ["query_format", "response_format"] {
                assert_eq!(
                    api::decode_as(
                        ApiType::ContractBytearray,
                        metadata.2[field].as_str().unwrap()
                    )
                    .unwrap(),
                    format
                );
            }
            let nonce = index as u64 + 1;
            let query = client.submit(Operation::OracleQuery, json!({
                "sender_id":api::encode(ApiType::AccountPubkey,&sender.public_key().0),
                "oracle_id":oracle,"query":api::encode(ApiType::ContractBytearray,&query_bytes),
                "query_fee":QUERY_FEE,"fee":FEE,"query_ttl":{"type":"delta","value":10},
                "response_ttl":{"type":"delta","value":2}
            }), &sender, nonce).await;
            mine(&h, Kind::Micro).await;
            client.accepted(&query, height).await;
            history.push((query, height));
            let id = ae_state::oracles::query_id(
                sender.public_key(),
                &nonce.into(),
                owner.public_key().0,
            )
            .0;
            let query_path = format!(
                "{path}/queries/{}",
                api::encode(ApiType::OracleQueryId, &id)
            );
            let current = get(client.external, &query_path).await;
            assert_eq!(current.0, 200);
            assert_eq!(
                api::decode_as(ApiType::OracleQuery, current.2["query"].as_str().unwrap()).unwrap(),
                query_bytes
            );
            assert_eq!(current.2["ttl"], height + 10);
            advance(&h, &mut client, &mut height, response_height, abi).await;
            owner_nonce += 1;
            let response = client
                .submit(
                    Operation::OracleResponse,
                    json!({"oracle_id":oracle,
                "query_id":api::encode(ApiType::OracleQueryId,&id),
                "response":api::encode(ApiType::ContractBytearray,&response_bytes),
                "response_ttl":{"type":"delta","value":2},"fee":FEE}),
                    &owner,
                    owner_nonce,
                )
                .await;
            mine(&h, Kind::Micro).await;
            client.accepted(&response, height).await;
            history.push((response, height));
            let current = get(client.external, &query_path).await;
            assert_eq!(current.0, 200);
            assert_eq!(
                api::decode_as(
                    ApiType::OracleResponse,
                    current.2["response"].as_str().unwrap()
                )
                .unwrap(),
                response_bytes
            );
            assert_eq!(current.2["ttl"], height + 2);
            client
                .account(
                    sender.public_key(),
                    nonce,
                    BALANCE - nonce * (FEE + QUERY_FEE),
                )
                .await;
            client
                .account(
                    owner.public_key(),
                    owner_nonce,
                    BALANCE - owner_nonce * FEE + nonce * QUERY_FEE,
                )
                .await;
            ids.push((query_path, height + 2));
            if persist && index == 0 {
                let exit = within(running.shutdown()).await.unwrap();
                assert!(exit.status().joined && exit.status().failure.is_none());
                assert!(public.status().joined && builders.status().joined);
                drop((h, public, builders, exit));
                running = load()
                    .launch(commands(&lab), || Ok(Default::default()))
                    .unwrap();
                h = running.handle();
                ready(&mut h).await;
                assert!(h.connections().is_none());
                [public, builders] = running
                    .listen_http_group(vec![external(), internal()], None)
                    .await
                    .unwrap()
                    .try_into()
                    .ok()
                    .unwrap();
                client.external = public.status().address;
                client.internal = builders.status().address;
                assert_eq!(get(client.external, &ids[0].0).await.2, current.2);
                client
                    .account(
                        sender.public_key(),
                        nonce,
                        BALANCE - nonce * (FEE + QUERY_FEE),
                    )
                    .await;
                client
                    .account(
                        owner.public_key(),
                        owner_nonce,
                        BALANCE - owner_nonce * FEE + nonce * QUERY_FEE,
                    )
                    .await;
            }
        }
        let expiry_start = height;
        let final_height = expiry_start + 3;
        for at in expiry_start..=final_height {
            advance(&h, &mut client, &mut height, at, abi).await;
            for (path, expiry) in &ids {
                let current = get(client.external, path).await;
                assert_eq!(current.0, if at <= *expiry { 200 } else { 404 });
                if at <= *expiry {
                    assert_eq!(current.2["ttl"], *expiry);
                }
            }
            let closed = get(client.external, &format!("{path}/queries?type=closed")).await;
            assert_eq!(closed.0, 200, "{}", closed.2);
            assert_eq!(
                closed.2["oracle_queries"].as_array().unwrap().len(),
                ids.iter().filter(|(_, expiry)| at <= *expiry).count()
            );
        }
        assert_eq!(
            get(client.external, &format!("{path}/queries")).await.2,
            json!({"oracle_queries":[]})
        );
        assert_eq!(get(client.external, &path).await.2["ttl"], oracle_ttl);
        client
            .account(sender.public_key(), 3, BALANCE - 3 * (FEE + QUERY_FEE))
            .await;
        client
            .account(
                owner.public_key(),
                owner_nonce,
                BALANCE - owner_nonce * FEE + 3 * QUERY_FEE,
            )
            .await;
        for (tx, at) in history {
            client.accepted(&tx, at).await;
        }
        let exit = within(running.shutdown()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert!(public.status().joined && builders.status().joined);
        drop((h, public, builders, exit));
    }
}

#[tokio::test]
async fn legacy_aevm_oracle_http_content_survives_lima_iris_and_ceres() {
    typed_lifecycle(1).await;
}

#[tokio::test]
async fn fate_oracle_http_encoding_survives_iris_and_ceres() {
    typed_lifecycle(3).await;
}
