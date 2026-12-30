use super::*;
use ae_node::http::{
    Target,
    construction::{Operation, schema::Endpoint},
};

#[path = "lifecycle/forks.rs"]
mod forks;

const BALANCE: u64 = 1_000_000_000_000_000_000;
const FEE: u64 = 100_000_000_000_000;
const QUERY_FEE: u64 = 7000;

struct Client {
    internal: SocketAddr,
    external: SocketAddr,
    prefix: Vec<u8>,
    hashed: bool,
}

async fn post(address: SocketAddr, path: &str, body: Value) -> (u16, Value) {
    let body = body.to_string();
    let (status, _, response) = request(address, &format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()
    )).await;
    (status, serde_json::from_slice(&response).unwrap())
}

impl Client {
    async fn submit(
        &self,
        operation: Operation,
        body: Value,
        signer: &Ed25519SecretKey,
        nonce: u64,
    ) -> SignedTransaction<Transaction> {
        // Nonces come from the configured builder's account and pool reads.
        assert!(body.get("nonce").is_none());
        let path = format!("/v3{}", Endpoint::Transaction(operation).path(true));
        let (status, result) = post(self.internal, &path, body).await;
        assert_eq!(status, 200, "{path}: {result}");
        let encoded = api::decode_as(ApiType::Transaction, result["tx"].as_str().unwrap()).unwrap();
        let tx = Transaction::decode(&encoded).unwrap();
        assert_eq!(tx.encode(), encoded);
        let TransactionLeaf::Oracle(oracle) = tx.leaf() else {
            panic!("oracle builder");
        };
        assert_eq!(oracle.operation().kind(), operation.kind());
        assert_eq!(oracle.account(), signer.public_key());
        assert_eq!(oracle.nonce(), &nonce.into());
        assert_eq!(oracle.fee(), &FEE.into());
        let mut payload = self.prefix.clone();
        if self.hashed {
            payload.extend(ae_crypto::blake2b_256(&encoded).0);
        } else {
            payload.extend(encoded);
        }
        let tx = SignedTransaction::new(tx, vec![signer.sign(&payload)]);
        let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
        assert_eq!(
            post(
                self.external,
                "/v3/transactions",
                json!({
                    "tx":api::encode(ApiType::Transaction, &tx.encode())
                })
            )
            .await,
            (200, json!({"tx_hash":hash}))
        );
        let pending = get(self.external, &format!("/v3/transactions/{hash}")).await;
        assert_eq!(pending.0, 200, "{}", pending.2);
        assert_eq!(pending.2["block_height"], -1);
        assert_eq!(pending.2["tx"]["nonce"], nonce);
        tx
    }

    async fn accepted(&self, tx: &SignedTransaction<Transaction>, height: u64) {
        let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
        let result = get(self.external, &format!("/v3/transactions/{hash}")).await;
        assert_eq!(result.0, 200, "{}", result.2);
        assert_eq!(result.2["block_height"], height);
        assert_eq!(
            result.2["encoded_tx"],
            api::encode(ApiType::Transaction, &tx.encode())
        );
    }

    async fn account(&self, key: AccountPublicKey, nonce: u64, balance: u64) {
        let result = get(
            self.external,
            &format!(
                "/v3/accounts/{}",
                api::encode(ApiType::AccountPubkey, &key.0)
            ),
        )
        .await;
        assert_eq!(result.0, 200, "{}", result.2);
        assert_eq!(result.2["nonce"], nonce);
        assert_eq!(result.2["balance"], balance);
    }
}

fn external() -> Config {
    Config {
        groups: ["external".into()].into(),
        ..config()
    }
}
fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["internal".into()].into(),
        ..config()
    }
}
fn registration(owner: &Ed25519SecretKey, ttl: u64) -> Value {
    json!({"account_id":api::encode(ApiType::AccountPubkey,&owner.public_key().0),
        "query_format":"question","response_format":"answer","query_fee":QUERY_FEE,
        "oracle_ttl":{"type":"delta","value":ttl},"fee":FEE,"abi_version":0})
}

pub(super) async fn mine(h: &node::Handle, kind: Kind) {
    let commands = h.commands().unwrap();
    let client = commands.client;
    let ticket = client.submit(Command::Blocks { count: 1, kind }).unwrap();
    let accepted = ticket.accepted().clone();
    let done = within(ticket.wait()).await.unwrap();
    assert!(Arc::ptr_eq(&done.accepted, &accepted));
    drop(accepted);
    assert!(
        done.result.as_ref().unwrap().command.result.is_ok(),
        "{done:?}"
    );
    // The root may already have acknowledged this exact child receipt.
    // It holds the output lock while checking the child and publishing.
    if !client.acknowledge(&done) {
        let Some(node::Output::OnDemand(root::Output::Command {
            generation,
            completion,
        })) = h.try_output()
        else {
            panic!(
                "missing or unexpected root output for command {}",
                done.accepted.id
            );
        };
        assert_eq!(generation, commands.number);
        assert!(Arc::ptr_eq(&completion, &done));
    }
    // Taking the output lock also lets a losing collector release its clone.
    assert!(h.try_output().is_none());
    assert!(client.front().is_none());
    assert_eq!(client.status().retained_requests, 1);
    drop(done);
    assert_eq!(client.status().retained_requests, 0);
}

async fn lifecycle(ceres: bool) {
    for persist in [false, true] {
        let lab = Lab::new();
        let sender = payer();
        let owner = Ed25519SecretKey::from_seed(&[71; 32]);
        lab.write(
            "alloc.json",
            serde_json::to_vec(&json!({
                api::encode(ApiType::AccountPubkey,&sender.public_key().0):BALANCE,
                api::encode(ApiType::AccountPubkey,&owner.public_key().0):BALANCE
            }))
            .unwrap(),
        );
        let forks = if ceres {
            json!({"1":0,"6":1})
        } else {
            json!({"1":0})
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
        assert!(h.connections().is_none(), "isolated development mode");
        let [public, builders]: [ae_node::http::Handle; 2] = running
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
            hashed: ceres,
        };
        let oracle = api::encode(ApiType::OraclePubkey, &owner.public_key().0);
        let path = format!("/v3/oracles/{oracle}");
        assert_eq!(get(client.external, &path).await.0, 404);
        mine(&h, Kind::Key).await;
        let registered = client
            .submit(
                Operation::OracleRegister,
                registration(&owner, 8),
                &owner,
                1,
            )
            .await;
        mine(&h, Kind::Micro).await;
        client.accepted(&registered, 1).await;
        assert_eq!(
            get(client.external, &path).await.2,
            json!({"id":oracle,
            "query_format":"question","response_format":"answer","query_fee":QUERY_FEE,"ttl":9,"abi_version":0})
        );
        let extended = client
            .submit(
                Operation::OracleExtend,
                json!({"oracle_id":oracle,
            "oracle_ttl":{"type":"delta","value":4},"fee":FEE}),
                &owner,
                2,
            )
            .await;
        mine(&h, Kind::Micro).await;
        client.accepted(&extended, 1).await;
        assert_eq!(get(client.external, &path).await.2["ttl"], 13);
        let mut queries = vec![];
        let mut ids = vec![];
        for nonce in 1..=2 {
            let tx = client.submit(Operation::OracleQuery, json!({
                "sender_id":api::encode(ApiType::AccountPubkey,&sender.public_key().0),
                "oracle_id":oracle,"query":api::encode(ApiType::ContractBytearray,&[0,255,nonce as u8]),
                "query_fee":QUERY_FEE,"fee":FEE,"query_ttl":{"type":"delta","value":4},
                "response_ttl":{"type":"delta","value":2}
            }), &sender, nonce).await;
            queries.push(tx);
            ids.push(
                ae_state::oracles::query_id(
                    sender.public_key(),
                    &nonce.into(),
                    owner.public_key().0,
                )
                .0,
            );
        }
        // Both are pending: the second automatic nonce must see the first.
        client.account(sender.public_key(), 0, BALANCE).await;
        mine(&h, Kind::Micro).await;
        for query in &queries {
            client.accepted(query, 1).await;
        }
        client
            .account(sender.public_key(), 2, BALANCE - 2 * (FEE + QUERY_FEE))
            .await;
        client
            .account(owner.public_key(), 2, BALANCE - 2 * FEE)
            .await;
        for (index, id) in ids.iter().enumerate() {
            let result = get(
                client.external,
                &format!("{path}/queries/{}", api::encode(ApiType::OracleQueryId, id)),
            )
            .await;
            assert_eq!(result.0, 200, "{}", result.2);
            assert_eq!(result.2["ttl"], 5);
            assert_eq!(
                api::decode_as(ApiType::OracleQuery, result.2["query"].as_str().unwrap()).unwrap(),
                [0, 255, index as u8 + 1]
            );
        }
        mine(&h, Kind::Key).await;
        let response = client
            .submit(
                Operation::OracleResponse,
                json!({"oracle_id":oracle,
            "query_id":api::encode(ApiType::OracleQueryId,&ids[0]),
            "response":api::encode(ApiType::ContractBytearray,&[0,255,42]),
            "response_ttl":{"type":"delta","value":2},"fee":FEE}),
                &owner,
                3,
            )
            .await;
        mine(&h, Kind::Micro).await;
        client.accepted(&response, 2).await;
        client
            .account(owner.public_key(), 3, BALANCE - 3 * FEE + QUERY_FEE)
            .await;
        let closed = get(client.external, &format!("{path}/queries?type=closed")).await;
        assert_eq!(closed.0, 200, "{}", closed.2);
        assert_eq!(closed.2["oracle_queries"].as_array().unwrap().len(), 1);
        assert_eq!(closed.2["oracle_queries"][0]["ttl"], 4);
        assert_eq!(
            api::decode_as(
                ApiType::OracleResponse,
                closed.2["oracle_queries"][0]["response"].as_str().unwrap()
            )
            .unwrap(),
            [0, 255, 42]
        );
        for height in 3..=15 {
            mine(&h, Kind::Key).await;
            let metadata = get(client.external, &path).await;
            assert_eq!(metadata.0, if height <= 13 { 200 } else { 404 });
            if height <= 13 {
                assert_eq!(metadata.2["ttl"], 13);
            }
            for (filter, id, exists) in [
                ("closed", ids[0], height <= 4),
                ("open", ids[1], height <= 5),
            ] {
                let list = get(client.external, &format!("{path}/queries?type={filter}")).await;
                assert_eq!(list.0, 200, "{}", list.2);
                assert_eq!(
                    list.2["oracle_queries"].as_array().unwrap().len(),
                    usize::from(exists)
                );
                assert_eq!(
                    get(
                        client.external,
                        &format!(
                            "{path}/queries/{}",
                            api::encode(ApiType::OracleQueryId, &id)
                        )
                    )
                    .await
                    .0,
                    if exists { 200 } else { 404 }
                );
            }
            client
                .account(
                    sender.public_key(),
                    2,
                    BALANCE
                        - 2 * FEE
                        - if height <= 5 {
                            2 * QUERY_FEE
                        } else {
                            QUERY_FEE
                        },
                )
                .await;
            client
                .account(owner.public_key(), 3, BALANCE - 3 * FEE + QUERY_FEE)
                .await;
        }
        for query in &queries {
            client.accepted(query, 1).await;
        }
        client.accepted(&response, 2).await;
        let exit = within(running.shutdown()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert!(public.status().joined && builders.status().joined);
        drop((h, public, builders, exit));
        if persist {
            // Release every owner, reopen the database, and use fresh listeners.
            let mut running = load()
                .launch(commands(&lab), || Ok(Default::default()))
                .unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let [public, builders]: [ae_node::http::Handle; 2] = running
                .listen_http_group(vec![external(), internal()], None)
                .await
                .unwrap()
                .try_into()
                .ok()
                .unwrap();
            client.external = public.status().address;
            client.internal = builders.status().address;
            client
                .account(sender.public_key(), 2, BALANCE - 2 * FEE - QUERY_FEE)
                .await;
            client
                .account(owner.public_key(), 3, BALANCE - 3 * FEE + QUERY_FEE)
                .await;
            assert_eq!(get(client.external, &path).await.0, 404);
            assert_eq!(
                get(client.external, &format!("{path}/queries")).await.2,
                json!({"oracle_queries":[]})
            );
            for query in &queries {
                client.accepted(query, 1).await;
            }
            // Reopening the chain does not retain producer leadership. Establish
            // a new key generation explicitly before requesting a microblock.
            mine(&h, Kind::Key).await;
            let next = client
                .submit(
                    Operation::OracleRegister,
                    registration(&owner, 4),
                    &owner,
                    4,
                )
                .await;
            mine(&h, Kind::Micro).await;
            client.accepted(&next, 16).await;
            assert_eq!(get(client.external, &path).await.2["ttl"], 20);
            client
                .account(owner.public_key(), 4, BALANCE - 4 * FEE + QUERY_FEE)
                .await;
            let exit = within(running.shutdown()).await.unwrap();
            assert!(exit.status().joined && exit.status().failure.is_none());
            assert!(public.status().joined && builders.status().joined);
            drop((h, public, builders, exit));
        }
    }
}

#[tokio::test]
async fn roma_oracle_http_build_sign_submit_expire_and_reopen_lifecycle() {
    lifecycle(false).await;
}

#[tokio::test]
async fn ceres_oracle_http_build_sign_submit_expire_and_reopen_lifecycle() {
    lifecycle(true).await;
}
