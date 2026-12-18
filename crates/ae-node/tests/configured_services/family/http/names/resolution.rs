// Signed fa2a6d7 name-recipient sequences through real HTTP construction,
// admission, tiny development mining and three joined runtime owners.
use super::*;
use ae_chain::repository::Roots;
use ae_node::http::{
    Target,
    construction::{Operation, schema::Endpoint},
};
use ae_state::names::{Error as NameError, NameResolver};
use ae_trie::{NodeReader, Trie, Value as Leaf};

const FIXTURE: &str = include_str!("../../../../fixtures/erlang_name_resolution_lifecycle.json");
const DIGEST: &str = "64ebb0b6f2cd47bc2d355ad0b85cc8b1024824ab16d4878b45952fed503e41d3";
const TREE_NAMES: [&str; 8] = [
    "accounts",
    "calls",
    "channels",
    "contracts",
    "names",
    "oracles",
    "name_expiry",
    "oracle_expiry",
];

fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn hash(value: &Value) -> Hash256 {
    Hash256(bytes(value).try_into().unwrap())
}
fn number(value: &Unsigned) -> Value {
    serde_json::from_str(&num_bigint::BigUint::from_bytes_be(value.as_bytes()).to_string()).unwrap()
}
fn signer(n: u8) -> Ed25519SecretKey {
    let mut seed = [0; 32];
    seed[31] = n;
    Ed25519SecretKey::from_seed(&seed)
}
fn prepared(lab: &Lab, protocol: u32) -> node::Prepared {
    let cfg = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_name_resolution"},
        "system":{"dev_mode":true},
        "chain":{"hard_forks":{"1":0,protocol.to_string():1},"consensus":{"0":{"type":"on_demand"}}},
        "http":{"internal":{"debug_endpoints":true}}
    }))
    .unwrap();
    let context = Context::new(Directories {
        home: lab.0.display().to_string(),
        data: lab.0.join("data").display().to_string(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &cfg.resolve(&context).unwrap(),
        None,
        &lab.0,
        &empty(),
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    assert!(open.chain().database().is_persistent());
    node::Prepared::new(open, Default::default()).unwrap()
}
fn entries<S: NodeReader>(tree: &Trie<S>) -> Value {
    let mut pairs: Vec<_> = tree
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<_> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Leaf::Bytes(value) = value else {
                panic!("raw state leaf")
            };
            (key, value)
        })
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    json!(
        pairs
            .into_iter()
            .map(|(key, value)| json!({"key":hex::encode(key),"value":hex::encode(value)}))
            .collect::<Vec<_>>()
    )
}
fn verify_state_at(db: &ae_storage::Database, top: Hash256, row: &Value) -> Hash256 {
    let view = db.view().unwrap();
    let trees = view.trees(top, Default::default()).unwrap();
    assert_eq!(
        trees.roots().hash(),
        hash(&row["state"]),
        "{}",
        row["phase"]
    );
    let roots: Vec<_> = Roots::of(&trees)
        .array()
        .into_iter()
        .map(|root| root.map_or_else(String::new, |h| hex::encode(h.0)))
        .collect();
    assert_eq!(json!(roots), row["roots"]);
    let collections = [
        trees.accounts.tree(),
        trees.calls.tree(),
        trees.channels.tree(),
        trees.contracts.tree(),
        trees.names.tree(),
        trees.oracles.tree(),
        trees.names.cache(),
        trees.oracles.cache(),
    ];
    for (name, tree) in TREE_NAMES.into_iter().zip(collections) {
        assert_eq!(entries(tree), row["trees"][name], "{} {name}", row["phase"]);
    }
    for observation in row["observations"].as_array().unwrap() {
        let key = hash(&observation["hash"]).0;
        let result = trees.names.resolve_account(key);
        let expected = &observation["recipient"];
        if let Some(id) = expected["id"].as_str() {
            assert_eq!(
                result.unwrap().as_ref(),
                api::decode_as(ApiType::AccountPubkey, id).unwrap()
            );
        } else {
            let error = match expected["error"].as_str().unwrap() {
                "name_not_found" => NameError::NameNotFound,
                "name_revoked" => NameError::NameRevoked,
                "pointer_id_not_found" => NameError::PointerNotFound,
                other => panic!("unexpected native name result {other}"),
            };
            assert_eq!(result.unwrap_err(), error);
        }
    }
    top
}
fn verify_state(db: &ae_storage::Database, row: &Value) -> Hash256 {
    let top = db.view().unwrap().status().tip.unwrap();
    verify_state_at(db, top, row)
}
async fn verify_http(address: SocketAddr, row: &Value) {
    for observation in row["observations"].as_array().unwrap() {
        let name = observation["name"].as_str().unwrap();
        let encoded = api::encode(ApiType::Name, &hash(&observation["hash"]).0);
        let expected = &observation["entry"];
        for path in [
            format!("/v2/names/{name}"),
            format!("/v3/names/{name}"),
            format!("/v3/names/hash/{encoded}"),
        ] {
            let (code, _, body) = get(address, &path).await;
            if let Some(error) = expected["error"].as_str() {
                let reason = match error {
                    "name_not_found" => "Name not found",
                    "name_revoked" => "Name revoked",
                    _ => panic!(),
                };
                assert_eq!(
                    (code, body),
                    (404, json!({"reason":reason,"error_code":error})),
                    "{} {path}",
                    row["phase"]
                );
            } else {
                assert_eq!(
                    (code, body),
                    (200, expected.clone()),
                    "{} {path}",
                    row["phase"]
                );
            }
        }
    }
}
fn construction(tx: &Transaction) -> (Operation, Value) {
    match tx.leaf() {
        TransactionLeaf::Spend(tx) => (
            Operation::Spend,
            json!({
                "sender_id":api::encode(ApiType::AccountPubkey,tx.sender().as_ref()),
                "recipient_id":api::encode_id(tx.recipient()),"amount":number(tx.amount()),
                "fee":number(tx.fee()),"payload":api::encode(ApiType::Bytearray,tx.payload())
            }),
        ),
        TransactionLeaf::Name(tx) => {
            let mut body = json!({"account_id":api::encode(ApiType::AccountPubkey,tx.account().as_ref()),"fee":number(tx.fee())});
            let op = match tx.operation() {
                NameOperation::Preclaim { commitment } => {
                    body["commitment_id"] = json!(api::encode(ApiType::Commitment, commitment));
                    Operation::NamePreclaim
                }
                NameOperation::Claim {
                    name,
                    salt,
                    name_fee,
                } => {
                    body["name"] = json!(api::encode(ApiType::Name, name));
                    body["name_salt"] = number(salt);
                    body["name_fee"] = number(name_fee.as_ref().unwrap());
                    Operation::NameClaim
                }
                NameOperation::Update {
                    name,
                    name_ttl,
                    client_ttl,
                    pointers,
                } => {
                    body["name_id"] = json!(api::encode(ApiType::Name, name));
                    body["name_ttl"] = number(name_ttl);
                    body["client_ttl"] = number(client_ttl);
                    body["pointers"] = json!(pointers.iter().map(|p| json!({
                        "key":std::str::from_utf8(&p.key).unwrap(), "id":match &p.value {
                            ae_state::names::PointerValue::Id(id) => api::encode_id(*id),
                            ae_state::names::PointerValue::Data(_) => panic!("raw-data pointers require client-side transaction construction"),
                        }
                    })).collect::<Vec<_>>());
                    Operation::NameUpdate
                }
                NameOperation::Transfer { name, recipient } => {
                    body["name_id"] = json!(api::encode(ApiType::Name, name));
                    body["recipient_id"] = json!(api::encode_id(*recipient));
                    Operation::NameTransfer
                }
                NameOperation::Revoke { name } => {
                    body["name_id"] = json!(api::encode(ApiType::Name, name));
                    Operation::NameRevoke
                }
            };
            (op, body)
        }
        _ => panic!("name lifecycle transaction"),
    }
}
async fn post(address: SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    let body = body.to_string();
    let (code, _, bytes) = request(address, &format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len())).await;
    (
        code,
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|error| panic!("POST {path}: status {code}, invalid JSON: {error}")),
    )
}
async fn execute(
    h: &node::Handle,
    external: SocketAddr,
    internal: SocketAddr,
    row: &Value,
    index: usize,
) -> SignedTransaction<Transaction> {
    let reference = SignedTransaction::<Transaction>::decode(&bytes(&row["signed"])).unwrap();
    assert_eq!(reference.hash(), hash(&row["transaction_hash"]));
    let (operation, body) = construction(reference.transaction());
    assert!(
        body.get("nonce").is_none(),
        "construction resolves the live nonce"
    );
    let v3 = index.is_multiple_of(2);
    let version = if v3 { "v3" } else { "v2" };
    let path = format!("/{version}{}", Endpoint::Transaction(operation).path(v3));
    let (code, response) = post(internal, &path, &body).await;
    assert_eq!(code, 200, "{} {response}", row["phase"]);
    let raw = api::decode_as(ApiType::Transaction, response["tx"].as_str().unwrap()).unwrap();
    assert_eq!(raw, bytes(&row["transaction"]));
    let tx = Transaction::decode(&raw).unwrap();
    let key = signer(row["actor"].as_u64().unwrap() as u8);
    let payload = [
        b"ae_name_resolution".as_slice(),
        &ae_crypto::blake2b_256(&raw).0,
    ]
    .concat();
    let signed = SignedTransaction::new(tx, vec![key.sign(&payload)]);
    assert_eq!(signed.encode(), reference.encode());
    let expected_hash = api::encode(ApiType::TxHash, signed.hash().as_ref());
    let body = json!({"tx":api::encode(ApiType::Transaction,&signed.encode())});
    assert_eq!(
        post(external, &format!("/{version}/transactions"), &body).await,
        (200, json!({"tx_hash":expected_hash})),
        "{}",
        row["phase"]
    );
    assert_eq!(
        get(external, &format!("/v3/transactions/{expected_hash}"))
            .await
            .2["block_height"],
        -1
    );
    info::mine(h, 1, Kind::Micro).await;
    let (code, _, mined) = get(external, &format!("/v3/transactions/{expected_hash}")).await;
    assert_eq!(code, 200);
    assert_eq!(mined["block_height"], row["height"], "{}", row["phase"]);
    signed
}
async fn run(protocol: u32) {
    assert_eq!(hex::encode(ae_crypto::sha256(FIXTURE.as_bytes()).0), DIGEST);
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["network"], "ae_name_resolution");
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 5);
    let case = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["protocol"] == protocol)
        .unwrap();
    let rows = case["steps"].as_array().unwrap();
    assert_eq!(rows.len(), 13);
    let lab = Lab::new();
    fork_presets::write(&lab.0.join("data"), b"ae_name_resolution");
    let mut allocations = serde_json::Map::new();
    for n in 1..=3 {
        assert_eq!(
            signer(n).public_key().0,
            hash(&case["actors"][usize::from(n - 1)]).0
        );
        allocations.insert(
            api::encode(ApiType::AccountPubkey, signer(n).public_key().as_ref()),
            json!(10_000_000_000_000_000_000u64),
        );
    }
    lab.write(
        "data/aecore/.genesis/accounts_test.json",
        serde_json::to_vec(&allocations).unwrap(),
    );
    let mut locations = vec![];
    let mut last_top = None;
    for (stage, range) in [0..6, 6..11, 11..13].into_iter().enumerate() {
        let prepared = prepared(&lab, protocol);
        let db = prepared.configured().chain().database().clone();
        if let Some(top) = last_top {
            assert_eq!(db.view().unwrap().status().tip, Some(top));
        }
        let previous = if range.start == 0 {
            &case["initial"]
        } else {
            &rows[range.start - 1]
        };
        verify_state(&db, previous);
        for ((tx, location), row) in locations.iter().zip(rows) {
            assert_eq!(db.view().unwrap().location(*tx).unwrap(), Some(*location));
            verify_state_at(&db, *location, row);
        }
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let mut servers = running
            .listen_http_group(
                vec![
                    Config {
                        groups: ["external".into()].into(),
                        ..config()
                    },
                    Config {
                        target: Target::Internal,
                        groups: ["internal".into()].into(),
                        ..config()
                    },
                ],
                None,
            )
            .await
            .unwrap();
        assert_eq!(servers.len(), 2);
        let internal = servers.pop().unwrap();
        let external = servers.pop().unwrap();
        let address = external.status().address;
        verify_http(address, previous).await;
        for index in range {
            let row = &rows[index];
            let desired = row["height"].as_u64().unwrap();
            let height = {
                let view = db.view().unwrap();
                view.require_header(view.status().tip.unwrap())
                    .unwrap()
                    .common()
                    .height
            };
            assert!(desired >= height);
            if desired > height {
                info::mine(&h, (desired - height) as i64, Kind::Key).await;
                // Reopened producers establish a fresh key generation. Native
                // pre-transformations leave these selected early states intact.
                verify_state(
                    &db,
                    if index == 0 {
                        &case["initial"]
                    } else {
                        &rows[index - 1]
                    },
                );
            }
            let signed = execute(&h, address, internal.status().address, row, index).await;
            let top = verify_state(&db, row);
            let view = db.view().unwrap();
            assert_eq!(view.location(signed.hash()).unwrap(), Some(top));
            let ae_chain::block::Block::Micro(block) = view.require_block(top).unwrap() else {
                panic!("mined microblock")
            };
            assert_eq!(block.transactions, vec![signed.clone()]);
            drop(view);
            locations.push((signed.hash(), top));
            verify_http(address, row).await;
            last_top = Some(top);
        }
        let weak = Arc::downgrade(&db);
        let exit = within(running.shutdown()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert!(external.status().joined && internal.status().joined);
        drop((exit, h, external, internal, db));
        assert!(
            weak.upgrade().is_none(),
            "all runtime/database owners dropped"
        );
        println!(
            "Name recipient protocol {protocol}, stage {stage}: joined shutdown and exact native state, {} mined transactions retained",
            locations.len()
        );
    }
    assert_eq!(locations.len(), 13);
    println!(
        "Name recipient protocol {protocol}: 13 HTTP constructions, signatures, admissions and microblocks; 2 database reopens; 3 joined runtimes"
    );
}

#[tokio::test]
async fn lima_name_recipient_changes_survive_http_mining_and_reopens() {
    run(4).await;
}
#[tokio::test]
async fn iris_name_recipient_changes_survive_http_mining_and_reopens() {
    run(5).await;
}
#[tokio::test]
async fn ceres_name_recipient_changes_survive_http_mining_and_reopens() {
    run(6).await;
}
#[tokio::test]
async fn protocol7_name_recipient_changes_survive_http_mining_and_reopens() {
    run(7).await;
}
#[tokio::test]
async fn protocol8_name_recipient_changes_survive_http_mining_and_reopens() {
    run(8).await;
}
