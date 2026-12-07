//! Finite original-initiated pool exchange; no public peers or full node.
use ae_chain::repository::{Identity, Roots, ledger};
use ae_codec::headers::{Header, HeaderMode};
use ae_mempool::pool::{Event, Location, PushOutcome, Signed};
use ae_p2p::{message, noise, runtime as net};
use ae_protocol::{Activation, NetworkProfile, Protocol};
use ae_state::{Trees, accounts::Account};
use ae_storage::{Database, pool::worker};
use ae_sync::pool::{self, Connection};
use ae_types::{AccountPublicKey, Hash256, PeerPublicKey};
use serde_json::{Value, json};
use std::{
    future::Future,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::net::TcpStream;

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .unwrap()
}
fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn hash(value: &Value) -> Hash256 {
    Hash256(bytes(value).try_into().unwrap())
}
fn signal(control: &Path, name: &str, value: &Value) {
    let temporary = control.join(format!("{name}.tmp"));
    assert!(!temporary.exists() && !control.join(name).exists());
    std::fs::write(&temporary, serde_json::to_vec(value).unwrap()).unwrap();
    std::fs::rename(temporary, control.join(name)).unwrap();
}
async fn observation(control: &Path, name: &str) -> Value {
    within(async {
        loop {
            match std::fs::read(control.join(name)) {
                Ok(raw) => {
                    assert!(raw.len() <= 1024 * 1024);
                    return serde_json::from_slice(&raw).unwrap();
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => panic!("{name}: {error}"),
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}
fn profile(data: &Value) -> NetworkProfile {
    assert_eq!(data["network_id"], "ae_pool_storage");
    assert_eq!(data["protocol"], 1);
    NetworkProfile::custom(
        b"ae_pool_storage".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::try_from(1).unwrap(),
        }],
    )
    .unwrap()
}
fn bootstrap(directory: &Path, data: &Value, profile: &NetworkProfile) -> Arc<Database> {
    let Header::Key(header) =
        Header::decode(&bytes(&data["header"]), HeaderMode::ProofOfWork).unwrap()
    else {
        panic!()
    };
    let identity = Identity::new(
        profile,
        Header::Key(header.clone()).hash().unwrap(),
        ae_crypto::blake2b_256(b"pool-mnesia-reference"),
    );
    let db = Arc::new(Database::open(directory, identity).unwrap());
    assert!(db.view().unwrap().status().tip.is_none());
    let mut trees = Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        channels: Default::default(),
        calls: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    for row in data["accounts"].as_array().unwrap() {
        let key = AccountPublicKey(bytes(&row[0]).try_into().unwrap());
        trees
            .accounts
            .enter(&Account::deserialize(key, &bytes(&row[1])).unwrap())
            .unwrap();
    }
    let prepared = ledger::bootstrap(
        &db.view().unwrap(),
        profile,
        &header,
        &trees,
        Default::default(),
    )
    .unwrap();
    db.commit(prepared).unwrap();
    db
}
fn start_worker(db: Arc<Database>, profile: &NetworkProfile, data: &Value) -> worker::Worker {
    assert_eq!(
        data["policy"],
        json!({"minimum_miner_gas_price":"1", "nonce_baseline":"1",
        "nonce_offset":"5", "tx_ttl":"20", "future_nonce_ttl":"3", "invalid_tx_ttl":"5", "allow_reentry":false})
    );
    worker::Worker::spawn(
        db,
        profile.clone(),
        ae_storage::pool::Config {
            policy: ae_mempool::pool::Config {
                minimum_miner_gas_price: 1.into(),
                nonce_baseline: 1.into(),
                nonce_offset: 5.into(),
                tx_ttl: 20.into(),
                future_nonce_ttl: 3.into(),
                invalid_tx_ttl: 5.into(),
                allow_reentry: false,
                ..Default::default()
            },
            ..Default::default()
        },
        worker::Settings {
            origins_interval: None,
            ..Default::default()
        },
    )
    .unwrap()
}
fn unchanged_chain(db: &Database, data: &Value) -> Value {
    let view = db.view().unwrap();
    let header = Header::decode(&bytes(&data["header"]), HeaderMode::ProofOfWork).unwrap();
    let tip = header.hash().unwrap();
    assert_eq!(view.status().revision, 1);
    assert_eq!(view.status().tip, Some(tip));
    view.verify_tip().unwrap();
    assert_eq!(view.require_header(tip).unwrap(), header);
    let record = view.require_record(tip).unwrap();
    let trees = view.trees(tip, Default::default()).unwrap();
    assert_eq!(Roots::of(&trees), record.roots);
    assert_eq!(record.roots.state.hash().0, header.common().state_hash);
    for row in data["accounts"].as_array().unwrap() {
        let key = AccountPublicKey(bytes(&row[0]).try_into().unwrap());
        let account = trees.accounts.lookup(key).unwrap().unwrap();
        assert_eq!(account.serialize().unwrap(), bytes(&row[1]));
    }
    assert!(
        view.location(hash(&data["transaction_hash"]))
            .unwrap()
            .is_none()
    );
    json!({"tip":hex::encode(tip.0), "state":hex::encode(record.roots.state.hash().0),
        "revision":1, "accounts":data["accounts"]})
}
async fn membership(db: &Database, client: &worker::Client, data: &Value) -> Value {
    let hash = hash(&data["transaction_hash"]);
    let stored = db.pool_view().unwrap();
    assert_eq!(stored.members(2).unwrap(), vec![hash]);
    assert_eq!(stored.location(hash).unwrap(), Location::Pool);
    let transaction = stored.transaction(hash).unwrap().unwrap();
    assert_eq!(transaction.encode(), bytes(&data["signed_wire"]));
    assert_eq!(
        ae_tx::storage::encode(&transaction, Default::default()).unwrap(),
        bytes(&data["signed_record"])
    );
    drop(stored);
    let peek = within(client.peek(2, None, None).unwrap()).await.unwrap();
    assert_eq!(peek.len(), 1);
    assert_eq!(peek[0].hash(), hash);
    let sender = AccountPublicKey(bytes(&data["accounts"][0][0]).try_into().unwrap());
    assert_eq!(
        within(client.max_nonce(sender).unwrap()).await.unwrap(),
        Some(1.into())
    );
    json!({"hash":hex::encode(hash.0), "wire":data["signed_wire"], "max_nonce":1})
}
async fn idle_after_remote_finish(handle: &mut pool::Handle) -> pool::Status {
    within(async {
        loop {
            let status = handle.status();
            assert!(status.running);
            assert_eq!(status.last_failure, None);
            assert_eq!(status.counts.failures, 0);
            if status.incoming == 0 && status.operations == 0 {
                return status;
            }
            handle.changed().await.unwrap();
        }
    })
    .await
}

#[test]
#[ignore = "requires the pinned real original pool owners and bounded localhost coordinator"]
fn original_outgoing_pool_sync_admits_and_restores_one_valid_spend() {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let control = PathBuf::from(std::env::var_os("AE_NATIVE_POOL_CONTROL").unwrap());
        assert!(control.is_dir());
        let raw = include_bytes!("fixtures/native_pool_admission.json");
        assert_eq!(hex::encode(ae_crypto::sha256(raw).0), "d35c46e20b4b899bc13dd7b14fda9bc10741a3fd0c7d3467bea8161c7f3cf93e");
        let data: Value = serde_json::from_slice(raw).unwrap();
        let profile = profile(&data);
        let directory = control.join("rust-db");
        assert!(!directory.exists());
        let mut db = bootstrap(&directory, &data, &profile);
        let identity = db.view().unwrap().identity().clone();
        let original_chain = unchanged_chain(&db, &data);
        assert!(db.pool_view().unwrap().members(2).unwrap().is_empty());
        let transaction = Arc::new(Signed::decode(&bytes(&data["signed_wire"])).unwrap());
        assert_eq!(transaction.hash(), hash(&data["transaction_hash"]));
        let local = noise::Identity::from_secret([2; 32]);
        let mut native_identity = None;
        let mut previous_generation = None;
        let mut observations = vec![];
        for session in 1..=2 {
            let worker = start_worker(db.clone(), &profile, &data);
            let client = worker.client();
            if session == 1 {
                let accepted = within(client.push(transaction.clone(), Event::Created, false).unwrap()).await.unwrap();
                assert_eq!(accepted.outcome, PushOutcome::Accepted { hash:transaction.hash(), inserted:true, event:Event::Created });
            }
            let durable = membership(&db, &client, &data).await;
            assert_eq!(unchanged_chain(&db, &data), original_chain);
            let ready = observation(&control, &format!("native-ready-{session}.json")).await;
            assert_eq!(ready["session"], session);
            assert_eq!(ready["genesis"], original_chain["tip"]);
            let peer = PeerPublicKey(bytes(&ready["peer"]).try_into().unwrap());
            if let Some(previous) = native_identity { assert_eq!(peer, previous); }
            native_identity = Some(peer);
            let port = u16::try_from(ready["port"].as_u64().unwrap()).unwrap();
            assert_ne!(port, 0);
            let socket = within(TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port))).await.unwrap();
            let network = noise::Network::new(1, identity.genesis, b"ae_pool_storage").unwrap();
            let (transport, events, driver) = within(net::establish(socket, &local, &network,
                noise::Role::Initiator(peer), net::Config::default())).await.unwrap();
            assert_eq!(transport.peer(), peer);
            let generation = transport.generation().clone();
            if let Some(previous) = &previous_generation { assert_ne!(&generation, previous); }
            previous_generation = Some(generation);
            let (mut handle, forwarded, service) = pool::create(db.clone(), client.clone(), pool::Config::default()).unwrap();
            let task = tokio::spawn(service.run());
            within(handle.attach(Connection::new(transport.clone(), events, driver).unwrap(), false).unwrap().wait()).await.unwrap();
            signal(&control, &format!("rust-attached-{session}.json"), &json!({"session":session,"peer":hex::encode(local.public_key().0)}));
            let native = observation(&control, &format!("native-complete-{session}.json")).await;
            assert_eq!(native["session"], session);
            assert_eq!(native["hash"], data["transaction_hash"]);
            assert_eq!(native["wire"], data["signed_wire"]);
            assert_eq!(native["max_nonce"], 1);
            assert_eq!(native["received_events"], if session == 1 {1} else {0});
            assert_eq!(native["fetched"], if session == 1 {1} else {0});
            let status = idle_after_remote_finish(&mut handle).await;
            assert_eq!(status.local, pool::Local::Idle);
            assert_eq!((status.counts.fetched, status.counts.admitted, status.counts.rejected, status.counts.completed), (0,0,0,0));
            assert_eq!(membership(&db, &client, &data).await, durable);
            assert_eq!(unchanged_chain(&db, &data), original_chain);
            let close = message::Message::new(message::Kind::Close, 1, Default::default(), Default::default()).unwrap();
            assert!(matches!(within(transport.send(&close).unwrap()).await, Ok(net::Reply::Sent)));
            handle.shutdown();
            let stopped = within(task).await.unwrap();
            assert!(!stopped.running);
            assert_eq!((stopped.peers, stopped.incoming, stopped.operations), (0,0,0));
            assert!(transport.is_closed());
            drop((handle, forwarded, transport));
            drop(client);
            let stopped_worker = worker.shutdown().unwrap();
            assert!(!stopped_worker.running && stopped_worker.joined);
            assert_eq!(stopped_worker.queued, 0);
            assert!(!stopped_worker.in_flight);
            let weak = Arc::downgrade(&db);
            drop(db);
            assert!(weak.upgrade().is_none(), "all real Rust database owners must be gone");
            signal(&control, &format!("rust-closed-{session}.json"), &json!({"session":session,"joined":true,"database_owner_gone":true}));
            db = Arc::new(Database::open(&directory, identity.clone()).unwrap());
            assert_eq!(unchanged_chain(&db, &data), original_chain);
            assert_eq!(db.pool_view().unwrap().members(2).unwrap(), vec![transaction.hash()]);
            observations.push(json!({"session":session,"native":native,"rust":durable,"joined":true,"owner_reopened":true}));
        }
        let final_weak = Arc::downgrade(&db);
        drop(db);
        assert!(final_weak.upgrade().is_none());
        signal(&control, "rust-complete.json", &json!({"sessions":observations,"chain":original_chain,"final_owner_gone":true}));
        println!("Original outgoing pool fetch, real durable admission and same-peer owner reopen passed");
    });
}
